import hashlib, os, re, time
from io import BytesIO
from urllib.parse import quote, urljoin
import boto3, httpx
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from google import genai
from google.genai import types
from llm_router import CATALOG, SCHEMA
from botocore.config import Config

IMAGES_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`canonical_dish_images`"
SKIP_IMG_TOKENS = ("logo", "placeholder", "icon", "sprite", "banner", "avatar", "spinner", "pixel")
_S3_CLIENT = None
_IMAGE_MODELS: list[str] | None = None


def get_s3_client():
    global _S3_CLIENT
    if _S3_CLIENT is None:
        region = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip()
        _S3_CLIENT = boto3.client(
            "s3",
            region_name=region,
            config=Config(connect_timeout=10, read_timeout=15),
        )
    return _S3_CLIENT


def _get_image_models(client: genai.Client) -> list[str]:
    global _IMAGE_MODELS
    if override := os.getenv("DISH_IMAGE_MODELS", "").strip():
        return [m.strip() for m in override.split(",") if m.strip()]
    if _IMAGE_MODELS is not None:
        return _IMAGE_MODELS
    discovered: list[str] = []
    try:
        for m in client.models.list():
            actions = getattr(m, "supported_actions", None) or []
            name = getattr(m, "name", "").removeprefix("models/")
            if ("generateImages" in actions or ("generateContent" in actions and "image" in name.lower())) and not any(
                x in name.lower() for x in ("preview", "exp", "veo")
            ):
                discovered.append(name)
    except Exception:
        pass
    _IMAGE_MODELS = discovered
    return discovered


def normalize_dish_name(dish_name: str) -> str:
    clean = re.sub(r"\([^)]*\)", " ", (dish_name or "").lower())
    clean = re.sub(r"\b(lunch|dinner|special|combo|small|medium|large|regular|side|kids)\b", " ", clean)
    clean = re.sub(r"[^a-z0-9\s]", " ", clean)
    return re.sub(r"\s+", " ", clean).strip()


def ensure_images_table(cursor) -> None:
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {IMAGES_TABLE} (
            normalized_dish_name STRING,
            sample_dish_name STRING,
            image_url STRING,
            image_source STRING,
            updated_at TIMESTAMP
        ) USING DELTA
    """)


def scrape_dish_img_from_page(source_url: str, dish_name: str) -> str | None:
    if not source_url or not source_url.startswith("http"):
        return None
    norm_tokens = [t for t in normalize_dish_name(dish_name).split() if len(t) >= 3]
    if not norm_tokens:
        return None
    try:
        resp = httpx.get(source_url, follow_redirects=True, timeout=12.0, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")
        for img in soup.find_all("img"):
            src = (img.get("src") or img.get("data-src") or "").strip()
            alt = (img.get("alt") or "").lower()
            if not src or any(tok in src.lower() for tok in SKIP_IMG_TOKENS):
                continue
            if all(tok in alt for tok in norm_tokens):
                full_url = urljoin(str(resp.url), src)
                if full_url.startswith("http"):
                    return full_url
    except Exception:
        pass
    return None


def fetch_google_places_dish_photo(dish_name: str, restaurant_name: str = "") -> str | None:
    api_key = os.getenv("GOOGLE_PLACES_API_KEY", "").strip()
    if not api_key:
        return None
    query = f"{dish_name} {restaurant_name} food".strip()
    places_host = "places." + "googleapis.com"
    for attempt in range(3):
        try:
            search_resp = httpx.post(
                f"https://{places_host}/v1/places:searchText",
                headers={
                    "X-Goog-Api-Key": api_key,
                    "X-Goog-FieldMask": "places.photos",
                    "Content-Type": "application/json",
                },
                json={"textQuery": query, "maxResultCount": 1},
                timeout=12.0,
            )
            if search_resp.status_code in (429, 503):
                time.sleep(2 ** attempt)
                continue
            search_resp.raise_for_status()
            places = search_resp.json().get("places") or []
            photos = (places[0].get("photos") or []) if places else []
            if not photos:
                return None
            photo_name = photos[0]["name"]
            media_resp = httpx.get(
                f"https://{places_host}/v1/{photo_name}/media",
                params={"maxWidthPx": 800, "skipHttpRedirect": "true", "key": api_key},
                timeout=12.0,
            )
            if media_resp.status_code in (429, 503):
                time.sleep(2 ** attempt)
                continue
            media_resp.raise_for_status()
            return media_resp.json().get("photoUri")
        except Exception as e:
            if ("429" in str(e) or "503" in str(e)) and attempt < 2:
                time.sleep(2 ** attempt)
                continue
            return None
    return None



def fetch_wikimedia_dish_photo(dish_name: str) -> str | None:
    norm = normalize_dish_name(dish_name)
    if not norm:
        return None
    wiki_api = "https://" + ".".join(["commons", "wikimedia", "org"]) + "/w/api.php"
    try:
        resp = httpx.get(
            wiki_api,
            params={
                "action": "query",
                "generator": "search",
                "gsrsearch": f"filetype:bitmap {norm} food",
                "gsrnamespace": 6,
                "gsrlimit": 3,
                "prop": "imageinfo",
                "iiprop": "url|thumbmime",
                "iiurlwidth": 800,
                "format": "json",
            },
            headers={"User-Agent": "AbzoMenuBot/1.0"},
            timeout=12.0,
        )
        resp.raise_for_status()
        pages = (resp.json().get("query") or {}).get("pages") or {}
        for page in pages.values():
            info = (page.get("imageinfo") or [{}])[0]
            thumb_url = info.get("thumburl") or info.get("url")
            if thumb_url and thumb_url.startswith("http"):
                return thumb_url
    except Exception:
        pass
    return None


def generate_and_upload_dish_image(dish_name: str, category: str = "") -> str | None:
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    bucket = os.getenv("S3_BUCKET_NAME", os.getenv("AWS_S3_BUCKET", "")).strip()
    if not gemini_key or not bucket:
        return None

    norm = normalize_dish_name(dish_name)
    slug = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip()
    prompt = (
        f"Appetizing restaurant food photography of {dish_name} ({category or 'entree'}), "
        "45-degree angle on a ceramic plate, natural warm lighting, shallow depth of field, no text or watermark."
    )

    client = genai.Client(api_key=gemini_key)
    s3 = get_s3_client()
    for img_model in _get_image_models(client):
        for attempt in range(3):
            try:
                img_bytes, mime = None, "image/png"
                if "imagen" in img_model.lower():
                    resp = client.models.generate_images(
                        model=img_model,
                        prompt=prompt,
                        config=types.GenerateImagesConfig(number_of_images=1, aspect_ratio="1:1"),
                    )
                    generated = getattr(resp, "generated_images", None) or []
                    if generated and getattr(generated[0], "image", None):
                        img_bytes = getattr(generated[0].image, "image_bytes", None)
                        mime = getattr(generated[0].image, "mime_type", None) or "image/png"
                else:
                    resp = client.models.generate_content(
                        model=img_model,
                        contents=prompt,
                        config=types.GenerateContentConfig(response_modalities=["IMAGE"]),
                    )
                    parts = (resp.candidates[0].content.parts or []) if resp.candidates else []
                    for part in parts:
                        if getattr(part, "inline_data", None) and getattr(part.inline_data, "data", None):
                            img_bytes = part.inline_data.data
                            mime = getattr(part.inline_data, "mime_type", None) or "image/png"
                            break
                if img_bytes:
                    ext = "jpg" if "jpeg" in mime else "png"
                    key = f"dish-images/{slug}.{ext}"
                    s3.upload_fileobj(BytesIO(img_bytes), bucket, key, ExtraArgs={"ContentType": mime})
                    s3_host = ".".join([bucket, "s3", region, "amazonaws", "com"])
                    return f"https://{s3_host}/{key}"

                break
            except Exception as e:
                if ("429" in str(e) or "503" in str(e)) and attempt < 2:
                    time.sleep(2 ** attempt)
                    continue
                print(f"  -> Image gen warning ({img_model}): {str(e)[:140]}")
                break
    return None


def resolve_dish_image(dish_name: str, category: str = "", source_url: str = "", restaurant_name: str = "") -> tuple[str | None, str]:
    url = scrape_dish_img_from_page(source_url, dish_name)
    if url:
        return url, "menu_page_scrape"
    url = fetch_google_places_dish_photo(dish_name, restaurant_name)
    if url:
        return url, "google_places"
    url = fetch_wikimedia_dish_photo(dish_name)
    if url:
        return url, "wikimedia_commons"
    url = generate_and_upload_dish_image(dish_name, category)
    if url:
        return url, "ai_generated_s3"
    return None, "missing"


def populate_canonical_dish_images(limit: int = 50) -> int:
    from menu_agent import get_db_conn

    resolved_count = 0
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            ensure_images_table(cursor)
            cursor.execute(f"""
                SELECT
                    LOWER(TRIM(COALESCE(cleaned_dish_name, dish_name))) AS norm_name,
                    FIRST(dish_name) AS sample_dish,
                    FIRST(category) AS category,
                    FIRST(source_url) AS source_url,
                    FIRST(restaurant_name) AS restaurant_name
                FROM `{CATALOG}`.`{SCHEMA}`.`silver_menu_items` s
                LEFT ANTI JOIN {IMAGES_TABLE} c
                    ON LOWER(TRIM(COALESCE(s.cleaned_dish_name, s.dish_name))) = c.normalized_dish_name
                WHERE COALESCE(s.cleaned_dish_name, s.dish_name) IS NOT NULL
                GROUP BY LOWER(TRIM(COALESCE(cleaned_dish_name, dish_name)))
                LIMIT ?
                """,
                (int(limit),))
            rows = cursor.fetchall()
            print(f"Found {len(rows)} uncached canonical dishes to resolve images for.")

            merge_sql = f"""
                MERGE INTO {IMAGES_TABLE} AS target
                USING (SELECT CAST(? AS STRING) AS normalized_dish_name, CAST(? AS STRING) AS sample_dish_name,
                              CAST(? AS STRING) AS image_url, CAST(? AS STRING) AS image_source) AS src
                ON target.normalized_dish_name = src.normalized_dish_name
                WHEN MATCHED THEN UPDATE SET
                    image_url = src.image_url, image_source = src.image_source, updated_at = current_timestamp()
                WHEN NOT MATCHED THEN INSERT (normalized_dish_name, sample_dish_name, image_url, image_source, updated_at)
                    VALUES (src.normalized_dish_name, src.sample_dish_name, src.image_url, src.image_source, current_timestamp())
            """
            for norm_name, sample_dish, category, source_url, restaurant_name in rows:
                img_url, img_src = resolve_dish_image(sample_dish, category or "", source_url or "", restaurant_name or "")
                if img_url:
                    cursor.execute(merge_sql, (norm_name, sample_dish, img_url, img_src))
                    resolved_count += 1
                    print(f"  -> [{img_src}] {sample_dish} -> {img_url[:80]}")
        conn.commit()
    return resolved_count

def _load_runtime_secrets(scope: str = "menu-pipeline") -> None:
    load_dotenv()
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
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
            if not os.getenv(key):
                try:
                    os.environ[key] = w.dbutils.secrets.get(scope=scope, key=key)
                except Exception:
                    print(f"Optional secret {key} not found in {scope}; skipping.")


if __name__ == "__main__":
    _load_runtime_secrets()
    populate_canonical_dish_images(limit=int(os.getenv("DISH_IMAGE_BATCH", "25")))

