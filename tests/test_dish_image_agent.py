from unittest.mock import MagicMock, patch
from dish_image_agent import normalize_dish_name, scrape_dish_img_from_page, resolve_dish_image
from types import SimpleNamespace
import dish_image_agent
import os

def test_normalize_dish_name_strips_modifiers():
    assert normalize_dish_name("Lunch Chicken Parmigiana (GF)") == "chicken parmigiana"
    assert normalize_dish_name("Large Spicy Tuna Roll!") == "spicy tuna roll"

def test_scrape_dish_img_from_page_matches_alt_and_skips_placeholders():
    html = """
    <html><body>
      <img src="/static/placeholder.png" alt="Chicken Shawarma" />
      <img src="/images/chicken-shawarma.jpg" alt="Chicken Shawarma Plate" />
    </body></html>
    """
    fake_resp = MagicMock(text=html, url="https://example.com")
    fake_resp.raise_for_status = MagicMock()
    with patch("dish_image_agent.httpx.get", return_value=fake_resp):
        url = scrape_dish_img_from_page("https://example.com", "Chicken Shawarma")
        assert url == "https://example.com" + "/images/chicken-shawarma.jpg"

def test_resolve_dish_image_falls_back_to_wikimedia():
    with (
        patch("dish_image_agent.scrape_dish_img_from_page", return_value=None),
        patch("dish_image_agent.fetch_google_places_dish_photo", return_value=None),
        patch("dish_image_agent.fetch_wikimedia_dish_photo", return_value="https://wikimedia.org"),
    ):
        url, src = resolve_dish_image("Lula Kabob", "Entrees", "https://example.com", "Kaza Maza")
        assert url == "https://wikimedia.org"
        assert src == "wikimedia_commons"

def test_fetch_google_places_dish_photo(monkeypatch):
    monkeypatch.setenv("GOOGLE_PLACES_API_KEY", "test-places-key")
    search_resp = MagicMock(status_code=200)
    search_resp.raise_for_status = MagicMock()
    search_resp.json.return_value = {"places": [{"photos": [{"name": "places/abc/photos/123"}]}]}

    media_resp = MagicMock(status_code=200)
    media_resp.raise_for_status = MagicMock()
    media_resp.json.return_value = {"photoUri": "https://googleusercontent.com"}

    with patch("dish_image_agent.httpx.post", return_value=search_resp) as mock_post, patch(
        "dish_image_agent.httpx.get", return_value=media_resp
    ) as mock_get:
        url = dish_image_agent.fetch_google_places_dish_photo("Box Combo", "Raising Cane's")
        assert url == "https://googleusercontent.com"
        assert "places.googleapis.com/v1/places:searchText" in mock_post.call_args[0][0]
        assert "/v1/places/abc/photos/123/media" in mock_get.call_args[0][0]

def test_generate_and_upload_dish_image_retries_429_and_uploads_s3(monkeypatch):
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
        assert mock_s3.upload_fileobj.called

def test_populate_canonical_dish_images_uses_parameterized_sql():
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = [
        ("chicken xiao long bao", "Chicken Xiao Long Bao", "Dim Sum", "https://example.com", "Din Tai Fung")
    ]
    mock_conn = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with patch("menu_agent.get_db_conn", return_value=mock_conn), patch(
        "dish_image_agent.resolve_dish_image", return_value=("https://example.com", "menu_page_scrape")
    ):
        count = dish_image_agent.populate_canonical_dish_images(limit=10)
        assert count == 1
        select_call_args = mock_cursor.execute.call_args_list[1][0]
        assert "LIMIT ?" in select_call_args[0]
        assert select_call_args[1] == (10,)
        merge_call_args = mock_cursor.execute.call_args_list[2][0]
        assert "MERGE INTO" in merge_call_args[0]
        assert merge_call_args[1][2] == "https://example.com"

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
