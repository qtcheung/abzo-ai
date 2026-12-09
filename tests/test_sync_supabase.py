import uuid, os, pytest 
from unittest.mock import patch, MagicMock
from sync_supabase import to_uuid, extract_city, upsert_to_supabase, sync_gold_tables

def test_to_uuid_deterministic():
    u1 = to_uuid("restaurant", "ChIJ123")
    u2 = to_uuid("restaurant", "ChIJ123")
    assert uuid.UUID(u1)
    assert u1 == u2
    assert u1 != to_uuid("menu_item", "ChIJ123")    

def test_to_uuid_rejects_empty():
    with pytest.raises(ValueError): to_uuid("", "ChIJ123")
    with pytest.raises(ValueError): to_uuid("restaurant", "   ")
    
def test_extract_city(): 
    assert extract_city("21627 Valley Blvd, Walnut, CA 91789, USA") == "Walnut"
    assert extract_city("1155 East Route 66, Glendora, CA 91740") == "Glendora"
    assert extract_city("") == "Unknown"

def test_upsert_to_supabase_batches_and_headers():
    rows = [{"id": str(i)} for i in range(1200)]
    with (patch.dict(os.environ, {
        "SUPABASE_URL": "https://supabase.co", 
        "SUPABASE_SERVICE_ROLE_KEY": "test-key"}),
        patch("sync_supabase.httpx.post") as mock_post,):
        count = upsert_to_supabase("restaurants", rows, batch_size=500)
        assert count == 1200
    assert mock_post.call_count == 3
    assert [len(c.kwargs["json"]) for c in mock_post.call_args_list] == [500, 500, 200]

def test_sync_gold_tables_propagates_image_url():
    s3_url = "https://amazonaws.com"
    mock_cursor = MagicMock()
    mock_cursor.fetchall.side_effect = [
        [("rest_1", "Din Tai Fung", "123 Main St, Arcadia, CA 91006, USA", 34.13, -118.05)],
        [
            ("item_1", "rest_1", "Chicken XLB", "Chicken Xiao Long Bao", "Dim Sum", "Steamed dumplings", 16.5, s3_url),
            ("item_2", "rest_1", "Bone Broth", "Bone Broth", "Soup", "Rich broth", 8.0, "https://umibuffet.com"),
        ],
    ]
    mock_conn = MagicMock()
    mock_conn.__enter__.return_value = mock_conn
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with patch("sync_supabase.get_db_conn", return_value=mock_conn), patch(
        "sync_supabase.upsert_to_supabase", side_effect=lambda table, rows, **kw: len(rows)
    ) as mock_upsert:
        sync_gold_tables()
        assert mock_upsert.call_count == 2
        menu_call = mock_upsert.call_args_list[1]
        assert menu_call[0][0] == "menu_items"
        assert menu_call[0][1][0]["image_url"] == s3_url
        assert menu_call[0][1][1]["image_url"] is None
