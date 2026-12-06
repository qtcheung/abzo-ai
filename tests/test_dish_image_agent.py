from unittest.mock import patch, MagicMock
from dish_image_agent import normalize_dish_name, scrape_dish_img_from_page, resolve_dish_image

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
