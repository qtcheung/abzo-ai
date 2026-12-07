from unittest.mock import MagicMock, patch
import flutterflow_skills
import flutterflow_ux_agent


def test_inspect_supabase_contract_parses_tables_and_rpc(monkeypatch):
    monkeypatch.setenv("SUPABASE_URL", "https://supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_ROLE_KEY", "test-service-key")

    openapi_resp = MagicMock(status_code=200)
    openapi_resp.raise_for_status = MagicMock()
    openapi_resp.json.return_value = {
        "definitions": {
            "menu_items": {"properties": {"id": {}, "dish_name": {}, "price": {}, "image_url": {}}},
            "swiper_feed": {"properties": {"menu_item_id": {}, "dish_name": {}, "image_url": {}}},
        },
        "paths": {
            "/rpc/get_nearby_swiper_feed": {
                "post": {
                    "parameters": [
                        {
                            "in": "body",
                            "schema": {
                                "properties": {
                                    "user_lat": {},
                                    "user_lng": {},
                                    "max_distance_miles": {},
                                }
                            },
                        }
                    ]
                }
            }
        },
    }

    rpc_resp = MagicMock(status_code=200)
    rpc_resp.json.return_value = [{"menu_item_id": "123", "dish_name": "Xiao Long Bao"}]

    with patch("flutterflow_skills.httpx.get", return_value=openapi_resp), patch(
        "flutterflow_skills.httpx.post", return_value=rpc_resp
    ):
        contract = flutterflow_skills.inspect_supabase_contract()

    assert contract["menu_items_has_image_url"] is True
    assert contract["swiper_feed_has_image_url"] is True
    assert contract["rpc_has_image_url"] is False
    assert contract["rpcs"]["get_nearby_swiper_feed"] == ["user_lat", "user_lng", "max_distance_miles"]


def test_generate_flutterflow_blueprint_uses_grounded_contract():
    sample_contract = {
        "tables": {"menu_items": ["id", "dish_name", "image_url"]},
        "rpcs": {"get_nearby_swiper_feed": ["user_lat", "user_lng", "max_distance_miles"]},
        "get_nearby_swiper_feed_return_columns": ["menu_item_id", "dish_name"],
        "menu_items_has_image_url": True,
        "swiper_feed_has_image_url": True,
        "rpc_has_image_url": False,
    }
    candidates = [{"provider": "gemini", "model_id": "gemini-2.5-flash", "base_url": "", "api_key_env": "GEMINI_API_KEY"}]

    with patch("flutterflow_ux_agent.get_ranked_models", return_value=candidates), patch(
        "flutterflow_ux_agent.generate_text", return_value="## 1. Supabase SQL Migration\nCREATE OR REPLACE FUNCTION..."
    ) as mock_gen:
        output = flutterflow_ux_agent.generate_flutterflow_blueprint(
            contract=sample_contract,
            spec_text="# Spec\n- `CravingCard`",
        )

    assert "Supabase SQL Migration" in output
    prompt_sent = mock_gen.call_args[0][2]
    assert "CravingCard" in prompt_sent
    assert '"rpc_has_image_url": false' in prompt_sent