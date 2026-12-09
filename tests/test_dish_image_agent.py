from unittest.mock import MagicMock, patch
from dish_image_agent import normalize_dish_name, resolve_dish_image
from types import SimpleNamespace
import dish_image_agent
import os

def test_normalize_dish_name_strips_modifiers():
    assert normalize_dish_name("Lunch Chicken Parmigiana (GF)") == "chicken parmigiana"
    assert normalize_dish_name("Large Spicy Tuna Roll!") == "spicy tuna roll"

def test_resolve_dish_image_returns_missing_when_s3_fails():
    with patch("dish_image_agent.generate_and_upload_dish_image", return_value=None):
        url, src = resolve_dish_image("Lula Kabob", "Entrees", "https://example.com", "Kaza Maza")
        assert url is None
        assert src == "missing"

def test_generate_and_upload_dish_image_retries_429_and_uploads_s3(monkeypatch):
    monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "")
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "")
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    monkeypatch.setenv("S3_BUCKET_NAME", "abzo-test-bucket")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("DISH_IMAGE_MODELS", "imagen-3.0-generate-002")

    img_item = SimpleNamespace(image=SimpleNamespace(image_bytes=b"fake-png-bytes", mime_type="image/png"))
    success_resp = SimpleNamespace(generated_images=[img_item])

    mock_client = MagicMock()
    mock_client.models.generate_images.side_effect = [Exception("429 RESOURCE_EXHAUSTED"), success_resp]
    mock_s3 = MagicMock()

    with patch("dish_image_agent.genai.Client", return_value=mock_client), patch(
        "dish_image_agent.get_s3_client", return_value=mock_s3
    ), patch("dish_image_agent.time.sleep") as mock_sleep:
        url = dish_image_agent.generate_and_upload_dish_image("Spicy Pork Dumplings", "Dim Sum")
        assert url is not None
        assert "dish-images/" in url
        assert mock_sleep.called

def test_populate_canonical_dish_images_uses_parameterized_sql():
    mock_cursor = MagicMock()
    mock_cursor.fetchall.side_effect = [
        [],  # blocked_urls
        [],  # blocked_domains
        [],  # blocked_sources
        [("chicken xiao long bao", "Chicken Xiao Long Bao", "Dim Sum", "Steamed soup dumplings", "https://example.com", "Din Tai Fung")],
    ]
    mock_conn = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with patch("menu_agent.get_db_conn", return_value=mock_conn), patch(
        "dish_image_agent.resolve_dish_image", return_value=("https://example.com", "menu_page_scrape")
    ):
        count = dish_image_agent.populate_canonical_dish_images(limit=10)
        assert count == 1
        executed = [c[0] for c in mock_cursor.execute.call_args_list]
        select_call = next(args for args in executed if "LEFT ANTI JOIN" in args[0])
        assert "LIMIT ?" in select_call[0]
        assert select_call[1] == (10,)
        merge_call = next(args for args in executed if "MERGE INTO" in args[0])
        assert merge_call[1][2] == "https://example.com"


def test_load_runtime_secrets_databricks_env(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "13.3")
    for key in (
        "DATABRICKS_SERVER_HOSTNAME",
        "DATABRICKS_HTTP_PATH",
        "DATABRICKS_TOKEN",
        "GEMINI_API_KEY",
        "GOOGLE_PLACES_API_KEY",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_DEFAULT_REGION",
        "S3_BUCKET_NAME",
    ):
        monkeypatch.delenv(key, raising=False)

    mock_w = MagicMock()
    mock_w.dbutils.secrets.get.side_effect = lambda scope, key: f"mock_{key}"
    with patch("dish_image_agent.load_dotenv"), patch(
        "databricks.sdk.WorkspaceClient", return_value=mock_w
    ):
        dish_image_agent._load_runtime_secrets()

    assert os.environ["GEMINI_API_KEY"] == "mock_GEMINI_API_KEY"
    assert os.environ["S3_BUCKET_NAME"] == "mock_S3_BUCKET_NAME"


def test_load_runtime_secrets_local_env(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "local-key")
    with patch("dish_image_agent.load_dotenv") as mock_dotenv:
        dish_image_agent._load_runtime_secrets()
        assert mock_dotenv.called
    assert os.environ["GEMINI_API_KEY"] == "local-key"

def test_menu_agent_load_runtime_secrets_skips_missing_optional_secret(monkeypatch):
    import menu_agent

    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "13.3")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)

    def _mock_get(scope, key):
        if key == "OPENROUTER_API_KEY":
            raise Exception("Secret does not exist")
        return f"mock_{key}"

    mock_w = MagicMock()
    mock_w.dbutils.secrets.get.side_effect = _mock_get
    with patch("menu_agent.load_dotenv"), patch(
        "databricks.sdk.WorkspaceClient", return_value=mock_w
    ):
        menu_agent.load_runtime_secrets()

    assert os.environ["GEMINI_API_KEY"] == "mock_GEMINI_API_KEY"
    assert "OPENROUTER_API_KEY" not in os.environ

def test_is_verdict_accepted_rejects_storefronts_and_low_confidence():
    storefront = dish_image_agent.DishImageVerdict(
        primary_subject="building_or_exterior",
        detected_food_item="painted storefront mural",
        matches_target_dish=False,
        is_close_up_dish=False,
        confidence=0.98,
        rejection_reason="Building exterior",
    )
    low_conf = dish_image_agent.DishImageVerdict(
        primary_subject="prepared_food",
        detected_food_item="cheeseburger",
        matches_target_dish=True,
        is_close_up_dish=True,
        confidence=0.60,
        rejection_reason="Blurry",
    )
    valid = dish_image_agent.DishImageVerdict(
        primary_subject="prepared_food",
        detected_food_item="cheeseburger with melted cheddar",
        matches_target_dish=True,
        is_close_up_dish=True,
        confidence=0.95,
        rejection_reason="",
    )
    assert not dish_image_agent.is_verdict_accepted(storefront)
    assert not dish_image_agent.is_verdict_accepted(low_conf)
    assert dish_image_agent.is_verdict_accepted(valid)


def test_resolve_dish_image_skips_learned_blocked_domain_and_uses_s3():
    with (
        patch(
            "dish_image_agent.generate_and_upload_dish_image",
            return_value="https://amazonaws.com",
        ),
        patch("dish_image_agent.is_verdict_accepted", return_value=True),
    ):
        url, src = resolve_dish_image(
            "Cheeseburger",
            "Burgers",
            "https://badstorefront.com",
            "Burger Spot",
            blocked_domains={"badstorefront.com"},
        )
        assert src == "ai_generated_s3"
        assert "amazonaws.com" in url

def test_audit_existing_canonical_images_purges_non_food():
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = [
        ("cheeseburger", "Cheeseburger", "https://googleapis.com", "google_places"),
        ("pad thai", "Pad Thai", "https://amazonaws.com", "ai_generated_s3"),
    ]
    mock_conn = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    bad_verdict = dish_image_agent.DishImageVerdict(
        primary_subject="building_or_exterior",
        detected_food_item="restaurant storefront",
        matches_target_dish=False,
        is_close_up_dish=False,
        confidence=0.97,
        rejection_reason="Storefront photo",
    )
    good_verdict = dish_image_agent.DishImageVerdict(
        primary_subject="prepared_food",
        detected_food_item="plate of pad thai",
        matches_target_dish=True,
        is_close_up_dish=True,
        confidence=0.94,
        rejection_reason="",
    )

    with patch("menu_agent.get_db_conn", return_value=mock_conn), patch(
        "dish_image_agent.evaluate_dish_image", side_effect=[bad_verdict, good_verdict]
    ):
        stats = dish_image_agent.audit_existing_canonical_images(limit=50)
        assert stats == {"audited": 2, "kept": 1, "purged": 1}
        delete_calls = [c[0] for c in mock_cursor.execute.call_args_list if "DELETE FROM" in c[0][0]]
        assert len(delete_calls) == 1
        assert delete_calls[0][1] == ("cheeseburger",)
