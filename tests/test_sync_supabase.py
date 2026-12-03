import uuid, os, pytest 
from unittest.mock import patch, MagicMock
from sync_supabase import to_uuid, extract_city, upsert_to_supabase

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