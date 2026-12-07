import os
from pathlib import Path
import httpx

SPEC_PATH = Path(__file__).resolve().parent.parent / "prompts" / "flutterflow_spec.md"

def read_flutterflow_spec(path: Path = SPEC_PATH) -> str:
    return path.read_text(encoding="utf-8").strip()

def inspect_supabase_contract(
    sample_lat: float = 34.05,
    sample_lng: float = -117.95,
    max_distance_miles: float = 15.0,
) -> dict:
    supabase_url = os.environ["SUPABASE_URL"].rstrip("/")
    service_key = os.environ["SUPABASE_SERVICE_ROLE_KEY"].strip()
    headers = {
        "apikey": service_key,
        "Authorization": f"Bearer {service_key}",
        "Content-Type": "application/json",
    }

    openapi_resp = httpx.get(f"{supabase_url}/rest/v1/", headers=headers, timeout=15.0)
    openapi_resp.raise_for_status()
    spec = openapi_resp.json()

    tables: dict[str, list[str]] = {}
    for name, defn in (spec.get("definitions") or {}).items():
        props = defn.get("properties") or {}
        tables[name] = list(props.keys())

    rpcs: dict[str, list[str]] = {}
    for path, methods in (spec.get("paths") or {}).items():
        if not path.startswith("/rpc/"):
            continue
        rpc_name = path.removeprefix("/rpc/")
        params = (methods.get("post") or {}).get("parameters") or []
        arg_props: list[str] = []
        for param in params:
            if param.get("in") == "body":
                arg_props = list(((param.get("schema") or {}).get("properties") or {}).keys())
        rpcs[rpc_name] = arg_props

    rpc_sample_columns: list[str] = []
    if "get_nearby_swiper_feed" in rpcs:
        for radius in (max_distance_miles, 5000.0):
            try:
                rpc_resp = httpx.post(
                    f"{supabase_url}/rest/v1/rpc/get_nearby_swiper_feed",
                    headers=headers,
                    json={
                        "user_lat": sample_lat,
                        "user_lng": sample_lng,
                        "max_distance_miles": radius,
                    },
                    timeout=15.0,
                )
                if rpc_resp.status_code == 200:
                    rows = rpc_resp.json() or []
                    if rows and isinstance(rows[0], dict):
                        rpc_sample_columns = list(rows[0].keys())
                        break
            except Exception:
                pass

    return {
        "tables": tables,
        "rpcs": rpcs,
        "get_nearby_swiper_feed_return_columns": rpc_sample_columns,
        "menu_items_has_image_url": "image_url" in tables.get("menu_items", []),
        "swiper_feed_has_image_url": "image_url" in tables.get("swiper_feed", []),
        "rpc_has_image_url": "image_url" in rpc_sample_columns,
    }