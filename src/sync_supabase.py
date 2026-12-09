import os, uuid, httpx
from dotenv import load_dotenv 
from databricks import sql
from databricks.sdk.core import Config
from dish_image_agent import is_complete_menu_dish

SECRET_KEYS = [
    "SUPABASE_URL",
    "SUPABASE_SERVICE_ROLE_KEY",
    "DATABRICKS_SERVER_HOSTNAME",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_TOKEN",
]

def load_runtime_secrets(scope: str = "menu-pipeline"):
    load_dotenv()
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        os.environ.setdefault("STORAGE_MODE", "s3")
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        for key in SECRET_KEYS:
            if not os.getenv(key):
                os.environ[key] = w.dbutils.secrets.get(scope=scope, key=key)

def get_db_conn():
    http_path = os.environ["DATABRICKS_HTTP_PATH"]
    if os.path.exists(os.path.expanduser("~/.databrickscfg")):
        cfg = Config(profile="Tok")
        return sql.connect(
            server_hostname=cfg.host,
            http_path=http_path,
            credentials_provider=lambda: cfg.authenticate,
        )
    hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME") or os.getenv("DATABRICKS_HOST")
    return sql.connect(
        server_hostname=hostname,
        http_path=http_path,
        access_token=os.environ["DATABRICKS_TOKEN"].strip(),
    )

load_runtime_secrets()

def to_uuid(prefix: str, raw_id: str) -> str:
    if prefix is None or prefix.strip() == "":
        raise ValueError ("Prefix cannot be empty")

    if raw_id is None or raw_id.strip() == "":
        raise ValueError ("raw_id cannot be empty")

    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{prefix.strip()}:{raw_id.strip()}"))

def extract_city(address: str) -> str:
    parts = [p.strip() for p in (address or "").split(",") if p.strip()]
    if parts and parts[-1].upper() in ("USA", "UNITED STATES"):
        parts.pop()
    return parts[-2] if len(parts) >= 2 else "Unknown"

def upsert_to_supabase(table: str, rows: list[dict], batch_size: int = 500) -> int:
    if not rows:
        return 0

    supabase_url = os.environ["SUPABASE_URL"].rstrip("/")
    service_key = os.environ["SUPABASE_SERVICE_ROLE_KEY"].strip()
    url = f"{supabase_url}/rest/v1/{table}?on_conflict=id"

    headers = {
        "apikey": service_key,
        "Authorization": f"Bearer {service_key}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }

    for i in range(0, len(rows), batch_size):
        batch = rows[i : i + batch_size]
        resp = httpx.post(url,headers=headers, json=batch, timeout=30.0)
        resp.raise_for_status()
    return len(rows)                  

def sync_gold_tables():
    restaurant_rows = []
    synced_restaurant_ids = set()
    menu_rows = []
    seen_menu_ids = set()

    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            query = """
                    SELECT restaurant_id, restaurant_name, address, latitude, longitude 
                    FROM workspace.dbt_tcheung.dim_restaurants 
                    WHERE restaurant_id IS NOT NULL 
                    AND latitude IS NOT NULL AND longitude IS NOT NULL
                    """
            cursor.execute(query)
            rows = cursor.fetchall()
            for r_id, name, address, lat, lon in rows:
                synced_restaurant_ids.add(r_id)
                restaurant_rows.append({"id": to_uuid("restaurant", r_id), "name": name, "latitude": float(lat), "longitude": float(lon), "city": extract_city(address)})
    
            query = """
                    SELECT
                        sf.menu_item_id,
                        sf.restaurant_id,
                        sf.dish_name,
                        sf.cleaned_dish_name,
                        sf.category,
                        sf.description,
                        sf.price,
                        COALESCE(c.image_url, sf.image_url) AS image_url
                    FROM workspace.dbt_tcheung.swiper_feed sf
                    LEFT JOIN workspace.dbt_tcheung.canonical_dish_images c
                        ON LOWER(TRIM(COALESCE(sf.cleaned_dish_name, sf.dish_name))) = c.normalized_dish_name
                    WHERE sf.menu_item_id IS NOT NULL 
                    AND sf.restaurant_id IS NOT NULL
            """
            cursor.execute(query)
            rows = cursor.fetchall()
            for m_id, r_id, dish_name, cleaned_name, category, description, price, image_url in rows:
                if r_id not in synced_restaurant_ids:
                    continue
                if price is None or float(price) <= 0:
                    continue
                display_name = cleaned_name or dish_name
                if not is_complete_menu_dish(display_name, category or ""):
                    continue
                item_uuid = to_uuid("menu_item", m_id)
                if item_uuid in seen_menu_ids:
                    continue
                seen_menu_ids.add(item_uuid)
                raw_img = (image_url or "").strip()
                safe_img = raw_img if "amazonaws.com" in raw_img else None
                menu_rows.append({
                    "id": item_uuid,
                    "restaurant_id": to_uuid("restaurant", r_id),
                    "dish_name": display_name,
                    "price": float(price),
                    "category": category,
                    "description": description,
                    "image_url": safe_img,
                    "is_regional_benchmark": False,
                })
    r_count = upsert_to_supabase("restaurants", restaurant_rows)
    m_count = upsert_to_supabase("menu_items", menu_rows)
    print(f"Upsert {r_count} for restaurants")
    print(f"Upsert {m_count} for menu_items")

if __name__ == "__main__":
    sync_gold_tables()

