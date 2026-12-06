import json
from unittest.mock import patch, MagicMock
from model_bakeoff import verify_recovery_fix, evaluate_candidate, run_bakeoff

SAMPLE_PAGE = (
    "Joe's Taco Spot Official Menu - Authentic Street Food in Los Angeles, CA. "
    "Carne Asada Taco $4.50, Carnitas Burrito $11.00, Chicken Quesadilla $9.50, "
    "Chips and Guacamole $6.00 served fresh daily with housemade salsa and warm tortillas."
)

def test_verify_recovery_fix_accepts_grounded_dishes():
    restaurant = {"restaurant_name": "Joe's Taco Spot"}
    parsed = {
        "source_url": "https://yelp.com",
        "items": [
            {"name": "Carne Asada Taco", "price": 4.50},
            {"name": "Carnitas Burrito", "price": 11.00},
            {"name": "Chicken Quesadilla", "price": 9.50},
        ],
    }
    with patch("menu_agent.fetch_page_text", return_value=SAMPLE_PAGE):
        verified, count, err = verify_recovery_fix(restaurant, parsed)
        assert verified is True
        assert count == 3
        assert err == ""

def test_verify_recovery_fix_rejects_hallucinated_dishes():
    restaurant = {"restaurant_name": "Joe's Taco Spot"}
    parsed = {
        "source_url": "https://yelp.com",
        "items": [
            {"name": "Lobster Thermidor", "price": 45.00},
            {"name": "Truffle Risotto", "price": 32.00},
            {"name": "Wagyu Steak", "price": 65.00},
        ],
    }
    with patch("menu_agent.fetch_page_text", return_value=SAMPLE_PAGE):
        verified, count, err = verify_recovery_fix(restaurant, parsed)
        assert verified is False
        assert count == 0
        assert "FAILED_ORACLE" in err

def test_evaluate_candidate_parses_json_and_verifies():
    candidate = {"provider": "groq", "model_id": "llama-3.1-8b-instant", "base_url": "https://groq.com", "api_key_env": "GROQ_API_KEY"}
    restaurant = {"restaurant_name": "Joe's Taco Spot", "address": "123 Main St", "website": "https://joestacospot.com", "error_msg": "403 Forbidden"}
    llm_json = json.dumps({
        "source_url": "https://yelp.com",
        "items": [
            {"name": "Carne Asada Taco", "price": 4.50},
            {"name": "Carnitas Burrito", "price": 11.00},
            {"name": "Chicken Quesadilla", "price": 9.50},
        ],
        "proposed_rules": [],
    })
    with (
        patch("menu_agent.search_menu_urls", return_value=["https://yelp.com"]),
        patch("menu_agent.fetch_page_text", return_value=SAMPLE_PAGE),
        patch("model_bakeoff.generate_text", return_value=llm_json),
    ):
        res = evaluate_candidate(candidate, restaurant)
        assert res["verified"] is True
        assert res["items_count"] == 3

def test_run_bakeoff_records_outcomes_and_inserts_rows():
    mock_cursor = MagicMock()
    mock_conn = MagicMock()
    mock_conn.__enter__.return_value.cursor.return_value.__enter__.return_value = mock_cursor

    cands = [{"provider": "groq", "model_id": "llama-3.1-8b-instant", "base_url": "", "api_key_env": "GROQ_API_KEY"}]
    rests = [{"restaurant_id": "r1", "restaurant_name": "Joe's Taco Spot"}]
    eval_res = {"verified": True, "items_count": 3, "latency_sec": 1.2, "source_url": "https://yelp.com", "proposed_rules_json": "[]", "error_msg": "", "is_fatal_404": False}

    with (
        patch("menu_agent.get_db_conn", return_value=mock_conn),
        patch("model_bakeoff.sync_model_registry"),
        patch("model_bakeoff.ensure_bakeoff_table"),
        patch("model_bakeoff.select_bakeoff_candidates", return_value=cands),
        patch("model_bakeoff.fetch_403_restaurants", return_value=rests),
        patch("model_bakeoff.gather_restaurant_context", return_value=(["https://yelp.com"], {"https://yelp.com": SAMPLE_PAGE})),
        patch("model_bakeoff.evaluate_candidate", return_value=eval_res),
        patch("model_bakeoff.record_model_outcome") as mock_record,
    ):
        run_bakeoff(limit=1, max_models=1)
        mock_record.assert_called_once()
        assert mock_cursor.execute.call_count == 2
        assert "INSERT INTO" in mock_cursor.execute.call_args_list[0].args[0]


