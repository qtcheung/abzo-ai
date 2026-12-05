import os
import pytest
from unittest.mock import patch, MagicMock
from llm_router import (
    discover_live_models,
    get_ranked_models,
    record_model_outcome,
    generate_text,
    sync_model_registry,
)


def test_discover_live_models_filters_free_tools_only():
    mock_resp = MagicMock()
    mock_resp.json.return_value = {
        "data": [
            {
                "id": "meta-llama/llama-3.3-70b-instruct:free",
                "pricing": {"prompt": "0"},
                "supported_parameters": ["tools"],
            },
            {
                "id": "openai/gpt-4o",
                "pricing": {"prompt": "0.005"},
                "supported_parameters": ["tools"],
            },
        ]
    }

    with (
        patch.dict(os.environ, {"OPENROUTER_API_KEY": "test-key"}, clear=True),
        patch("llm_router.httpx.get", return_value=mock_resp),
    ):
        models = discover_live_models()
        assert len(models) == 1
        assert models[0]["model_id"] == "meta-llama/llama-3.3-70b-instruct:free"


def test_discover_live_models_groq_and_gemini_sorted_by_speed():
    mock_groq_resp = MagicMock()
    mock_groq_resp.json.return_value = {
        "data": [
            {"id": "llama-3.3-70b-versatile"},
            {"id": "llama-3.1-8b-instant"},
            {"id": "whisper-large-v3"},
        ]
    }
    mock_gemini_model = MagicMock()
    mock_gemini_model.name = "models/gemini-3.8-flash"
    mock_gemini_model.supported_actions = ["generateContent"]

    with (
        patch.dict(os.environ, {"GROQ_API_KEY": "g-key", "GEMINI_API_KEY": "gem-key"}, clear=True),
        patch("llm_router.httpx.get", return_value=mock_groq_resp),
        patch("llm_router.genai.Client") as mock_client,
    ):
        mock_client.return_value.models.list.return_value = [mock_gemini_model]
        models = discover_live_models()
        ids = [m["model_id"] for m in models]
        assert "whisper-large-v3" not in ids
        assert ids[-1] == "llama-3.3-70b-versatile"
        assert set(ids[:2]) == {"gemini-3.8-flash", "llama-3.1-8b-instant"}


def test_get_ranked_models_ci_fallback_without_cursor():
    sample = [{"provider": "gemini", "model_id": "gemini-3.8-flash"}]
    with patch("llm_router.discover_live_models", return_value=sample):
        result = get_ranked_models(cursor=None)
        assert result == sample


def test_get_ranked_models_queries_cursor_and_bootstraps_if_empty():
    cursor = MagicMock()
    cursor.fetchall.side_effect = [
        [],
        [("groq", "llama-3.1-8b-instant", "https://groq.com", "GROQ_API_KEY", 75.0)],
    ]
    with patch("llm_router.discover_live_models", return_value=[]):
        ranked = get_ranked_models(cursor)
        assert len(ranked) == 1
        assert ranked[0]["provider"] == "groq"
        assert ranked[0]["win_score"] == 75.0


def test_record_model_outcome_deactivates_on_404():
    cursor = MagicMock()
    cursor.fetchone.return_value = (2, 1, 5, 1.5, 0)

    record_model_outcome(
        cursor,
        "openrouter",
        "old-model:free",
        success=False,
        items_count=0,
        latency_sec=0.8,
        is_fatal_404=True,
    )

    update_params = cursor.execute.call_args_list[-1].args[1]
    assert update_params[0] is False


def test_generate_text_gemini(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
    candidate = {"provider": "gemini", "model_id": "gemini-3.8-flash", "api_key_env": "GEMINI_API_KEY"}
    with patch("llm_router.genai.Client") as mock_client:
        mock_inst = MagicMock()
        mock_inst.models.generate_content.return_value.text = "## Verdict: APPROVE"
        mock_client.return_value = mock_inst
        assert "APPROVE" in generate_text(candidate, "system", "user")


def test_generate_text_openai_compatible(monkeypatch):
    monkeypatch.setenv("GROQ_API_KEY", "fake-key")
    candidate = {
        "provider": "groq",
        "model_id": "llama-3.1-8b-instant",
        "base_url": "https://groq.com",
        "api_key_env": "GROQ_API_KEY",
    }
    with patch("llm_router.httpx.post") as mock_post:
        mock_post.return_value.json.return_value = {
            "choices": [{"message": {"content": "## Verdict: APPROVE"}}]
        }
        mock_post.return_value.raise_for_status = MagicMock()
        assert "APPROVE" in generate_text(candidate, "system", "user")


def test_sync_model_registry_executes_ddl_and_merge():
    cursor = MagicMock()
    sample = [
        {
            "provider": "groq",
            "model_id": "llama-3.1-8b-instant",
            "base_url": "https://groq.com",
            "api_key_env": "GROQ_API_KEY",
        }
    ]
    with patch("llm_router.discover_live_models", return_value=sample):
        count = sync_model_registry(cursor)
        assert count == 1
        assert cursor.execute.call_count == 3