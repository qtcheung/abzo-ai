"""
External source - Google (100% Autonomous Gemini Location Discovery)
"""
import os, sys
import requests
from datetime import datetime, timezone
from dotenv import load_dotenv
from pydantic import BaseModel, Field
from google import genai
from google.genai import types
from databricks import sql
from kafka_producer import MenuKafkaProducer
import time
from google.genai.errors import ServerError

SECRET_KEYS = [
    "GOOGLE_PLACES_API_KEY",
    "GEMINI_API_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_DEFAULT_REGION",
    "DATABRICKS_SERVER_HOSTNAME",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_TOKEN",
]


def load_runtime_secrets(scope: str = "menu-pipeline"):
    load_dotenv()
    for arg in sys.argv[1:]:
        if arg.startswith("--target-city=") and arg.split("=", 1)[1].strip():
            os.environ["TARGET_CITY"] = arg.split("=", 1)[1].strip()
        elif arg.startswith("--target-lat=") and arg.split("=", 1)[1].strip():
            os.environ["TARGET_LAT"] = arg.split("=", 1)[1].strip()
        elif arg.startswith("--target-lng=") and arg.split("=", 1)[1].strip():
            os.environ["TARGET_LNG"] = arg.split("=", 1)[1].strip()
    try:
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession

        dbutils = DBUtils(SparkSession.builder.getOrCreate())
        os.environ.setdefault("STORAGE_MODE", "s3")
        for key in SECRET_KEYS:
            if not os.getenv(key):
                try:
                    os.environ[key] = dbutils.secrets.get(scope=scope, key=key)
                except Exception:
                    print(f"Optional secret {key} not found in {scope}; skipping.")
    except Exception:
        pass


class NextSearchTarget(BaseModel):
    city: str = Field(description="City and state name, e.g. 'Rancho Cucamonga, CA'")
    latitude: float = Field(description="Center latitude for restaurant search")
    longitude: float = Field(description="Center longitude for restaurant search")
    radius_meters: float = Field(default=3000.0, description="Search radius in meters (2000 to 5000)")


class GooglePlacesExtractor:
    def __init__(self, monthly_limit: int = 1000, region_focus: str = "Southern California"):
        load_runtime_secrets()
        self.monthly_limit = monthly_limit
        self.region_focus = region_focus
        self.api_key = os.getenv("GOOGLE_PLACES_API_KEY")
        self.gemini_key = os.getenv("GEMINI_API_KEY")
        if not self.api_key:
            raise ValueError("Missing GOOGLE_PLACES_API_KEY")
        if not self.gemini_key:
            raise ValueError("Missing GEMINI_API_KEY")

        self.producer = MenuKafkaProducer()
        self.gemini_client = genai.Client(
            api_key=self.gemini_key,
            http_options=types.HttpOptions(timeout=15000),
        )

    def _get_db_conn(self):
        from databricks.sdk.core import Config

        token = (os.getenv("DATABRICKS_TOKEN") or "").strip()
        http_path = os.getenv("DATABRICKS_HTTP_PATH")
        if token:
            hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME") or os.getenv("DATABRICKS_HOST")
            return sql.connect(
                server_hostname=hostname,
                http_path=http_path,
                access_token=token,
            )
        cfg = Config(profile="Tok")
        return sql.connect(
            server_hostname=cfg.host,
            http_path=http_path,
            credentials_provider=lambda: cfg.authenticate,
        )

    def _ensure_tracking_tables(self, cursor):
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS workspace.dbt_tcheung.google_search_history (
                city STRING,
                latitude DOUBLE,
                longitude DOUBLE,
                radius_meters DOUBLE,
                results_count INT,
                searched_at TIMESTAMP
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS workspace.dbt_tcheung.google_api_usage (
                usage_month STRING,
                call_count INT
            )
        """)

    def check_and_increment_quota(self, cursor):
        current_month = datetime.now(timezone.utc).strftime("%Y-%m")
        cursor.execute(
            "SELECT call_count FROM workspace.dbt_tcheung.google_api_usage WHERE usage_month = ?",
            [current_month],
        )
        row = cursor.fetchone()
        count = int(row[0]) if row else 0
        if count >= self.monthly_limit:
            raise RuntimeError(f"Monthly Google Places quota ({self.monthly_limit}) reached for {current_month}.")

        if row:
            cursor.execute(
                "UPDATE workspace.dbt_tcheung.google_api_usage SET call_count = ? WHERE usage_month = ?",
                [count + 1, current_month],
            )
        else:
            cursor.execute(
                "INSERT INTO workspace.dbt_tcheung.google_api_usage VALUES (?, 1)",
                [current_month],
            )
        print(f"Google API usage: {count + 1}/{self.monthly_limit} calls for {current_month}")

    def choose_next_target_with_ai(self, cursor) -> NextSearchTarget:
        forced_city = (os.getenv("TARGET_CITY") or "").strip()
        if forced_city:
            lat_env = os.getenv("TARGET_LAT")
            lng_env = os.getenv("TARGET_LNG")
            if lat_env and lng_env:
                print(f"Using on-demand target city: {forced_city} ({lat_env}, {lng_env})")
                return NextSearchTarget(
                    city=forced_city,
                    latitude=float(lat_env),
                    longitude=float(lng_env),
                    radius_meters=3500.0,
                )

        cursor.execute("""
            SELECT city, ROUND(latitude, 3), ROUND(longitude, 3)
            FROM workspace.dbt_tcheung.google_search_history
            ORDER BY searched_at DESC
            LIMIT 100
        """)
        past_searches = [f"{r[0]} ({r[1]}, {r[2]})" for r in cursor.fetchall()]

        cursor.execute("""
            SELECT DISTINCT raw_payload:formattedAddress::STRING
            FROM workspace.dbt_tcheung.bronze_restaurants
            WHERE raw_payload:formattedAddress::STRING IS NOT NULL
            LIMIT 50
        """)
        sample_addresses = [r[0] for r in cursor.fetchall()]

        city_hint = f"Target specifically '{forced_city}'." if forced_city else (
            "Pick ONE new city or dense dining neighborhood in the target region that has NOT been searched yet "
            "(at least 5 km away from any already searched coordinates) with a high concentration of independent restaurants."
        )
        prompt = (
            f"You are an autonomous restaurant data-discovery planner focusing on {self.region_focus}.\n"
            f"Already searched coordinates: {past_searches or ['None yet']}.\n"
            f"Sample restaurant addresses already in our database: {sample_addresses[:15]}.\n\n"
            f"{city_hint} Return accurate center latitude, longitude, and a 3500.0 meter radius."
        )

        from google.genai.errors import ServerError, ClientError
        models_to_try = ["gemini-3.5-flash-lite","gemini-3.8-flash"]
        response = None
        for model_name in models_to_try:
            for attempt in range(3):
                try:
                    response = self.gemini_client.models.generate_content(
                        model=model_name,
                        contents=prompt,
                        config=types.GenerateContentConfig(
                            response_mime_type="application/json",
                            response_schema=NextSearchTarget,
                            temperature=0.4,
                        ),
                    )
                    break
                except ServerError as e:
                    if attempt == 2:
                        print(f"{model_name} overloaded (503), switching to fallback model...")
                        break
                    wait = 2 ** (attempt + 1)
                    print(f"{model_name} Gemini 503 high demand (attempt {attempt + 1}/3), retrying in {wait}s...")
                    time.sleep(wait)
            if response is not None:
                break
        if response is None:
            raise RuntimeError("All Gemini models returned 503 UNAVAILABLE.")
        target = NextSearchTarget.model_validate_json(response.text)
        print(f"AI selected next discovery target: {target.city} ({target.latitude}, {target.longitude})")
        return target

    def fetch_nearby_restaurants(self, target: NextSearchTarget, cursor):
        url = "https://places.googleapis.com/v1/places:searchNearby"
        google_headers = {
            "Content-Type": "application/json",
            "X-Goog-Api-Key": self.api_key,
            "X-Goog-FieldMask": "places.id,places.displayName,places.formattedAddress,places.location,places.types,places.primaryType,places.rating,places.photos,places.websiteUri",
        }
        # 4 non-overlapping passes x 20 maxResultCount = up to 80 unique places per city
        search_passes = [
            {"includedTypes": ["restaurant"], "rankPreference": "POPULARITY"},
            {"includedPrimaryTypes": ["mexican_restaurant", "chinese_restaurant", "thai_restaurant", "japanese_restaurant", "vietnamese_restaurant", "korean_restaurant"]},
            {"includedPrimaryTypes": ["american_restaurant", "hamburger_restaurant", "pizza_restaurant", "italian_restaurant", "seafood_restaurant", "barbecue_restaurant"]},
            {"includedPrimaryTypes": ["cafe", "breakfast_restaurant", "brunch_restaurant", "sandwich_shop", "fast_food_restaurant"]},
        ]
        seen_ids: set[str] = set()
        all_places: list[dict] = []

        for idx, pass_filter in enumerate(search_passes, start=1):
            self.check_and_increment_quota(cursor)
            request_payload = {
                **pass_filter,
                "maxResultCount": 20,
                "locationRestriction": {
                    "circle": {
                        "center": {"latitude": target.latitude, "longitude": target.longitude},
                        "radius": target.radius_meters,
                    }
                },
            }
            response = requests.post(url, headers=google_headers, json=request_payload, timeout=20)
            response.raise_for_status()
            batch = response.json().get("places", [])
            added = 0
            for place in batch:
                pid = place.get("id")
                if pid and pid not in seen_ids:
                    seen_ids.add(pid)
                    all_places.append(place)
                    added += 1
            print(f"  Pass {idx}/4 ({target.city}): +{added} unique places (total={len(all_places)})")

        return all_places

    def run_autonomous_ingestion(self):
        with self._get_db_conn() as conn, conn.cursor() as cursor:
            self._ensure_tracking_tables(cursor)
            target = self.choose_next_target_with_ai(cursor)

            places = self.fetch_nearby_restaurants(target, cursor)
            for place in places:
                place["source"] = "google"
                place["search_city"] = target.city
                self.producer.publish_event("raw_restaurants_events", place.get("id"), place)
            self.producer.flush()

            cursor.execute(
                "INSERT INTO workspace.dbt_tcheung.google_search_history VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP())",
                [target.city, target.latitude, target.longitude, target.radius_meters, len(places)],
            )
            print(f"Ingested {len(places)} unique restaurants for {target.city} and logged to google_search_history.")

if __name__ == "__main__":
    extractor = GooglePlacesExtractor()
    extractor.run_autonomous_ingestion()