import os, pytest
from unittest.mock import patch
from pr_verifier import review_diff

def test_review_diff_empty_approves_without_api_call():
    with (
        patch("pr_verifier.get_ranked_models") as mock_ranked,
        patch("pr_verifier.generate_text") as mock_gen,
    ):
        result = review_diff("   ")
        assert "## Verdict: APPROVE" in result
        mock_ranked.assert_not_called()
        mock_gen.assert_not_called()


def test_review_diff_passes_system_instruction():
    sample_candidates = [
        {
            "provider": "openrouter",
            "model_id": "meta-llama/llama-3.3-70b-instruct:free",
            "base_url": "https://openrouter.ai",
            "api_key_env": "OPENROUTER_API_KEY",
        }
    ]
    with (
        patch("pr_verifier.get_ranked_models", return_value=sample_candidates),
        patch("pr_verifier.generate_text", return_value="## Verdict: APPROVE") as mock_gen,
    ):
        result = review_diff("+ x = 1")
        assert result == "## Verdict: APPROVE"
        candidate_arg, sys_prompt_arg, user_prompt_arg = mock_gen.call_args.args
        assert candidate_arg == sample_candidates[0]
        assert "Mandatory Audit Checklist" in sys_prompt_arg
        assert "+ x = 1" in user_prompt_arg
