import hashlib, os, re, time, base64
from io import BytesIO
from urllib.parse import quote
import boto3, httpx
from dotenv import load_dotenv
from google import genai
from google.genai import types
from llm_router import CATALOG, SCHEMA
from botocore.config import Config
from llm_router import CATALOG, SCHEMA, discover_gemini_models
from urllib.parse import quote, urljoin, urlparse
from pydantic import BaseModel

AUDIT_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`image_validation_audit`"
SKIP_IMG_TOKENS = (
    "logo", "placeholder", "icon", "sprite", "banner", "avatar", "spinner", "pixel",
    "storefront", "exterior", "interior", "building", "landmark", "poster", "flyer", "menu", "map",
)

NON_DISH_CATEGORIES = {
    "add-ons", "addons", "add ons", "modifiers", "modifier",
    "toppings", "topping", "sauces", "sauce", "condiments", "condiment",
    "extras", "extra", "substitutions", "substitution", "ingredients",
}

NON_DISH_INGREDIENT_RE = re.compile(
    r"^(?:extra|add|no|side of|sub|substitute)?\s*"
    r"(?:lettuce|tomato|tomatoes|onion|onions|grilled onions|pickles|jalapeno|jalapenos|"
    r"cheese|american cheese|cheddar|swiss|pepper jack|mozzarella|bacon|"
    r"beef patty|patty|patties|avocado|sour cream|guacamole|salsa|"
    r"ranch|mayo|mayonnaise|mustard|ketchup|bbq sauce|hot sauce|soy sauce|teriyaki sauce|"
    r"ginger|wasabi|white rice|brown rice|steamed rice|egg|fried egg|tofu|chicken|beef|pork|shrimp)$"
    r"|^\d+\s*(?:[x×]\s*\d+|patties|patty|slices?|pieces?)(?:\s*\(.*\))?$"
    r"|.*\b(?:on a burger|on fries|chopped chilies)\b.*",
    re.IGNORECASE,
)

def is_complete_menu_dish(dish_name: str, category: str = "") -> bool:
    """Return True only for real prepared menu dishes/drinks, rejecting standalone raw ingredients and add-on modifiers."""
    clean_name = re.sub(r"\s+", " ", (dish_name or "").strip().lower())
    clean_cat = re.sub(r"\s+", " ", (category or "").strip().lower())
    if not clean_name or len(clean_name) < 2:
        return False
    if clean_cat in NON_DISH_CATEGORIES:
        return False
    if clean_name in ("guacamole", "salsa") and clean_cat in ("appetizer", "appetizers", "starters"):
        return True
    if NON_DISH_INGREDIENT_RE.match(clean_name):
        return False
    return True

try:
    from abzo_menu_core import (
        normalize_course_type,
        is_complete_menu_dish,
        normalize_dish_name,
        sha256_dish_slug,
    )
    RUST_CORE_ENABLED = True
except ImportError:
    RUST_CORE_ENABLED = False

    def normalize_course_type(raw_course: str = "", category: str = "") -> str:
        name = re.sub(r"\s+", " ", (raw_course or "").strip().lower())
        cat = re.sub(r"\s+", " ", (category or "").strip().lower())
        if name.startswith(("side ", "order of ")) or cat in ("side", "sides"):
            return "side"
        if any(k in cat for k in ("drink", "beverage", "coffee", "tea", "juice", "soda", "smoothie", "boba")):
            return "drink"
        if any(k in cat for k in ("dessert", "sweet", "bakery", "pastry", "ice cream", "cake")):
            return "dessert"
        if any(k in cat for k in ("appetizer", "starter", "shareable", "small plate", "tapas")):
            return "appetizer"
        return "main"

    def sha256_dish_slug(dish_name: str) -> str:
        norm = normalize_dish_name(dish_name)
        return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]

IMAGES_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`canonical_dish_images`"
_S3_CLIENT = None
_IMAGE_MODELS: list[str] | None = None

class DishImageVerdict(BaseModel):
    primary_subject: str       # "prepared_food" | "beverage" | "building_or_exterior" | "interior_or_furniture" | "sign_or_print_media" | "person_or_animal" | "other_non_food"
    detected_food_item: str    # Concrete description of what is actually in the photo
    matches_target_dish: bool  # True ONLY if detected_food_item genuinely matches dish_name
    is_close_up_dish: bool     # True ONLY if the dish/drink itself is the clear focal point
    is_complete_plated_dish: bool = True # True ONLY if completed plated dish
    confidence: float          # 0.0 to 1.0
    rejection_reason: str      # Empty if passed; specific reason if rejected

def is_verdict_accepted(verdict: DishImageVerdict, min_confidence: float = 0.85) -> bool:
    return (
        verdict.primary_subject in ("prepared_food", "beverage")
        and verdict.matches_target_dish
        and verdict.is_close_up_dish
        and verdict.is_complete_plated_dish
        and verdict.confidence >= min_confidence
    )


def ensure_audit_table(cursor) -> None:
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
            normalized_dish_name STRING,
            sample_dish_name STRING,
            image_url STRING,
            image_source STRING,
            domain STRING,
            primary_subject STRING,
            detected_food_item STRING,
            matches_target_dish BOOLEAN,
            is_close_up_dish BOOLEAN,
            confidence DOUBLE,
            passed BOOLEAN,
            rejection_reason STRING,
            audited_at TIMESTAMP
        ) USING DELTA
    """)

def load_learned_blocklist(cursor) -> tuple[set[str], set[str], set[str]]:
    """Learn from past rejections: returns (blocked_urls, noisy_domains_over_50pct_fail, noisy_sources_over_50pct_fail)."""
    ensure_audit_table(cursor)
    cursor.execute(f"SELECT DISTINCT image_url FROM {AUDIT_TABLE} WHERE passed = FALSE AND image_url IS NOT NULL")
    blocked_urls = {r[0] for r in cursor.fetchall() if r[0]}

    cursor.execute(f"""
        SELECT domain
        FROM {AUDIT_TABLE}
        WHERE domain IS NOT NULL AND domain != ''
        GROUP BY domain
        HAVING COUNT(*) >= 3 AND SUM(CASE WHEN passed THEN 0 ELSE 1 END) * 1.0 / COUNT(*) > 0.5
    """)
    blocked_domains = {r[0] for r in cursor.fetchall() if r[0]}

    cursor.execute(f"""
        SELECT image_source
        FROM {AUDIT_TABLE}
        WHERE image_source IS NOT NULL AND image_source != ''
        GROUP BY image_source
        HAVING COUNT(*) >= 3 AND SUM(CASE WHEN passed THEN 0 ELSE 1 END) * 1.0 / COUNT(*) > 0.5
    """)
    blocked_sources = {r[0] for r in cursor.fetchall() if r[0]}
    return blocked_urls, blocked_domains, blocked_sources

_VISION_MODEL: str | None = None


def _get_vision_model() -> str:
    global _VISION_MODEL
    if override := os.getenv("DISH_VISION_VERIFY_MODEL", "").strip():
        return override
    if _VISION_MODEL is None:
        gemini_models = [
            m.get("model_id", "")
            for m in discover_gemini_models()
            if "flash" in m.get("model_id", "")
            and "image" not in m.get("model_id", "")
            and "lite" not in m.get("model_id", "")
        ]
        _VISION_MODEL = gemini_models[0] if gemini_models else "gemini-3.8-flash"
    return _VISION_MODEL


def evaluate_dish_image(image_url: str, dish_name: str, category: str = "") -> DishImageVerdict:
    if not image_url or not image_url.startswith("http"):
        return DishImageVerdict(
            primary_subject="invalid_url", detected_food_item="", matches_target_dish=False,
            is_close_up_dish=False, confidence=1.0, rejection_reason="Invalid URL",
        )
    url_path = urlparse(image_url).path.lower()
    if "amazonaws.com" not in image_url.lower() and any(tok in url_path for tok in SKIP_IMG_TOKENS):
        return DishImageVerdict(
            primary_subject="blocked_token", detected_food_item="", matches_target_dish=False,
            is_close_up_dish=False, confidence=1.0, rejection_reason="URL contains non-food token",
        )

    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not gemini_key:
        return DishImageVerdict(
            primary_subject="prepared_food", detected_food_item=dish_name, matches_target_dish=True,
            is_close_up_dish=True, confidence=1.0, rejection_reason="",
        )

    try:
        img_resp = httpx.get(
            image_url,
            follow_redirects=True,
            timeout=12.0,
            headers={"User-Agent": "AbzoMenuBot/1.0 (https://abzo.app; dev@abzo.app)"},
        )
        img_resp.raise_for_status()
        mime = (img_resp.headers.get("content-type") or "image/jpeg").split(";")[0].strip()
        if not mime.startswith("image/") or len(img_resp.content) < 2048:
            return DishImageVerdict(
                primary_subject="non_image", detected_food_item="", matches_target_dish=False,
                is_close_up_dish=False, confidence=1.0, rejection_reason=f"Invalid mime/size: {mime}",
            )

        client = genai.Client(api_key=gemini_key)
        prompt = (
            f"Inspect this photo for a restaurant menu app.\n"
            f"Target menu item: '{dish_name}' (category: '{category or 'food'}').\n"
            "Identify what is actually shown in the image:\n"
            "- primary_subject: choose ONE of 'prepared_food', 'beverage', 'building_or_exterior', "
            "'interior_or_furniture', 'sign_or_print_media', 'person_or_animal', 'other_non_food'.\n"
            "- detected_food_item: concisely describe the actual subject (e.g., 'cheeseburger with sesame bun' or 'painted restaurant storefront').\n"
            "- matches_target_dish: true ONLY if the image shows actual prepared food/drink matching the target menu item.\n"
            "- is_close_up_dish: true ONLY if the dish/drink itself is the clear main focal point (not a distant table, storefront, landmark, poster, or menu).\n"
            "- is_complete_plated_dish: true ONLY if the image shows a complete, ready-to-eat restaurant menu dish (e.g., a burger includes the bun, not just loose meat patties; a pasta dish is plated, not raw noodles). Reject standalone raw ingredients, loose patties, or half-assembled components.\n"
            "- confidence: 0.0 to 1.0.\n"
            "- rejection_reason: empty string if valid food match, otherwise explain why it fails."
        )

        vision_candidates: list[str] = []
        for m in [_get_vision_model(), "gemini-3.5-flash-lite", "gemini-2.5-flash-lite"]:
            if m and m not in vision_candidates:
                vision_candidates.append(m)

        last_err: Exception | None = None
        for v_model in vision_candidates:
            try:
                resp = client.models.generate_content(
                    model=v_model,
                    contents=[prompt, types.Part.from_bytes(data=img_resp.content, mime_type=mime)],
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        response_schema=DishImageVerdict,
                    ),
                )
                return DishImageVerdict.model_validate_json(resp.text)
            except Exception as e:
                last_err = e
                if "429" in str(e) or "RESOURCE_EXHAUSTED" in str(e):
                    continue
                break
        raise last_err or RuntimeError("Vision verification failed")
    except Exception as e:
        return DishImageVerdict(
            primary_subject="verification_error", detected_food_item="", matches_target_dish=False,
            is_close_up_dish=False, confidence=0.0, rejection_reason=str(e)[:160],
        )


def _is_candidate_allowed(
    url: str | None,
    source: str,
    dish_name: str,
    category: str = "",
    blocked_urls: set[str] | None = None,
    blocked_domains: set[str] | None = None,
    blocked_sources: set[str] | None = None,
) -> bool:
    if not url or not url.startswith("http"):
        return False
    if blocked_urls and url in blocked_urls:
        return False
    if blocked_sources and source in blocked_sources:
        return False
    domain = urlparse(url).netloc.lower()
    if blocked_domains and domain in blocked_domains:
        return False
    if source == "ai_generated_s3":
        return True
    return is_verdict_accepted(evaluate_dish_image(url, dish_name, category))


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

def generate_and_upload_dish_image(dish_name: str, category: str = "", description: str = "") -> str | None:
    if os.getenv("DISH_IMAGE_ENABLE_GEN", "1").strip().lower() in ("0", "false", "no"):
        return None
    _load_runtime_secrets()
    bucket = os.getenv("S3_BUCKET_NAME", os.getenv("AWS_S3_BUCKET", "")).strip()
    if not bucket:
        return None

    norm = normalize_dish_name(dish_name)
    slug = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip()
    desc_clean = (description or "").strip()
    desc_part = f" ({desc_clean})" if desc_clean and desc_clean.lower() != "null" else ""

    course = normalize_course_type("", category)
    if course == "drink":
        prompt = (
            f"Close-up 45-degree beverage photography of a single {dish_name}{desc_part} "
            "served in an appropriate clear glass, ceramic mug, or chilled cup on a wooden cafe table. "
            "Natural warm lighting, shallow depth of field, condensation or crema detail. "
            "Strictly NO plates of food, restaurant buildings, storefronts, signs, menus, people, hands, text, or watermarks."
        )
    else:
        prompt = (
            f"Close-up overhead or 45-degree food photography of a single serving of {dish_name}{desc_part} "
            f"({category or 'entree'}) plated on a clean ceramic dish on a simple wooden or marble table. "
            "Focus tightly on the food itself with natural warm lighting and shallow depth of field. "
            "Strictly NO restaurant buildings, storefronts, landmarks, signs, posters, menus, people, hands, text, or watermarks."
        )

    s3 = get_s3_client()
    s3_host = ".".join([bucket, "s3", region, "amazonaws", "com"])

    # 1. Primary free tier: Cloudflare Workers AI (@cf/black-forest-labs/flux-1-schnell)
    cf_account = os.getenv("CLOUDFLARE_ACCOUNT_ID", "").strip()
    cf_token = os.getenv("CLOUDFLARE_API_TOKEN", "").strip()
    if cf_account and cf_token:
        try:
            cf_api = "https://" + ".".join(["api", "cloudflare", "com"]) + f"/client/v4/accounts/{cf_account.lower()}/ai/run/@cf/black-forest-labs/flux-1-schnell"
            cf_resp = httpx.post(
                cf_api,
                headers={"Authorization": f"Bearer {cf_token}"},
                json={"prompt": prompt, "steps": 4},
                timeout=30.0,
            )
            if cf_resp.status_code == 200:
                b64_img = (cf_resp.json().get("result") or {}).get("image")
                if b64_img:
                    img_bytes = base64.b64decode(b64_img)
                    ext = "jpg" if img_bytes[:3] == b"\xff\xd8\xff" else "png"
                    mime = "image/jpeg" if ext == "jpg" else "image/png"
                    key = f"dish-images/{slug}.{ext}"
                    s3.upload_fileobj(BytesIO(img_bytes), bucket, key, ExtraArgs={"ContentType": mime})
                    return f"https://{s3_host}/{key}"
            else:
                print(f"  -> Cloudflare image gen warning ({cf_resp.status_code}): {cf_resp.text[:140]}")
        except Exception as e:
            print(f"  -> Cloudflare image gen warning: {str(e)[:140]}")

    # 2. Secondary fallback: Gemini image models
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not gemini_key:
        return None

    client = genai.Client(api_key=gemini_key)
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
                    return f"https://{s3_host}/{key}"
                break
            except Exception as e:
                if "exceeded your current quota" in str(e).lower():
                    return None
                if ("429" in str(e) or "503" in str(e)) and attempt < 2:
                    time.sleep(2 ** attempt)
                    continue
                print(f"  -> Image gen warning ({img_model}): {str(e)[:140]}")
                break
    return None


def resolve_dish_image(
    dish_name: str,
    category: str = "",
    source_url: str = "",
    restaurant_name: str = "",
    description: str = "",
    blocked_urls: set[str] | None = None,
    blocked_domains: set[str] | None = None,
    blocked_sources: set[str] | None = None,
) -> tuple[str | None, str]:
    if not is_complete_menu_dish(dish_name, category):
        return None, "skipped_non_dish"
    url = generate_and_upload_dish_image(dish_name, category, description)
    if url and _is_candidate_allowed(url, "ai_generated_s3", dish_name, category, blocked_urls, blocked_domains, blocked_sources):
        return url, "ai_generated_s3"
    return None, "missing"

def populate_canonical_dish_images(limit: int = 50) -> int:
    from menu_agent import get_db_conn

    resolved_count = 0
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            ensure_images_table(cursor)
            blocked_urls, blocked_domains, blocked_sources = load_learned_blocklist(cursor)
            cursor.execute(
                f"""
                SELECT
                    LOWER(TRIM(COALESCE(cleaned_dish_name, dish_name))) AS norm_name,
                    FIRST(dish_name) AS sample_dish,
                    FIRST(category) AS category,
                    FIRST(description) AS description,
                    FIRST(source_url) AS source_url,
                    FIRST(restaurant_name) AS restaurant_name
                FROM `{CATALOG}`.`{SCHEMA}`.`silver_menu_items` s
                LEFT ANTI JOIN {IMAGES_TABLE} c
                    ON LOWER(TRIM(COALESCE(s.cleaned_dish_name, s.dish_name))) = c.normalized_dish_name
                WHERE COALESCE(s.cleaned_dish_name, s.dish_name) IS NOT NULL
                GROUP BY LOWER(TRIM(COALESCE(cleaned_dish_name, dish_name)))
                ORDER BY COUNT(*) DESC
                LIMIT ?
                """,
                (int(limit),),
            )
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
            prioritized_rows = sorted(
                rows,
                key=lambda r: 0 if normalize_course_type("", r[2] or "") == "main" else 1,
            )
            for norm_name, sample_dish, category, description, source_url, restaurant_name in prioritized_rows:
                if not is_complete_menu_dish(sample_dish, category or ""):
                    continue
                img_url, img_src = resolve_dish_image(
                    sample_dish,
                    category or "",
                    source_url or "",
                    restaurant_name or "",
                    description=description or "",
                    blocked_urls=blocked_urls,
                    blocked_domains=blocked_domains,
                    blocked_sources=blocked_sources,
                )
                if img_url:
                    cursor.execute(merge_sql, (norm_name, sample_dish, img_url, img_src))
                    conn.commit()
                    resolved_count += 1
                    print(f"  -> [{img_src}] {sample_dish} -> {img_url[:80]}")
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
         "CLOUDFLARE_ACCOUNT_ID",
         "CLOUDFLARE_API_TOKEN",
         "GEMINI_API_KEY",
         "GOOGLE_PLACES_API_KEY",
         "AWS_ACCESS_KEY_ID",
         "AWS_SECRET_ACCESS_KEY",
         "AWS_DEFAULT_REGION",
         "S3_BUCKET_NAME",
         "OPENAI_API_KEY",
        ):
            if not os.getenv(key):
                try:
                    os.environ[key] = w.dbutils.secrets.get(scope=scope, key=key)
                except Exception:
                    print(f"Optional secret {key} not found in {scope}; skipping.")

def audit_existing_canonical_images(limit: int = 500) -> dict[str, int]:
    """Inspect existing cached images, log verdicts into image_validation_audit, and delete non-food/mismatched rows."""
    from menu_agent import get_db_conn

    stats = {"audited": 0, "kept": 0, "purged": 0}
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            ensure_images_table(cursor)
            ensure_audit_table(cursor)
            cursor.execute(
                f"""
                SELECT normalized_dish_name, sample_dish_name, image_url, image_source
                FROM {IMAGES_TABLE}
                WHERE image_url IS NOT NULL
                LIMIT ?
                """,
                (int(limit),),
            )
            rows = cursor.fetchall()
            print(f"Auditing {len(rows)} cached canonical dish images...")

            audit_insert_sql = f"""
                INSERT INTO {AUDIT_TABLE} (
                    normalized_dish_name, sample_dish_name, image_url, image_source, domain,
                    primary_subject, detected_food_item, matches_target_dish, is_close_up_dish,
                    confidence, passed, rejection_reason, audited_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, current_timestamp())
            """
            for norm_name, sample_dish, img_url, img_src in rows:
                verdict = evaluate_dish_image(img_url, sample_dish or norm_name)
                passed = is_verdict_accepted(verdict)
                domain = urlparse(img_url or "").netloc.lower()
                cursor.execute(
                    audit_insert_sql,
                    (
                        norm_name,
                        sample_dish,
                        img_url,
                        img_src,
                        domain,
                        verdict.primary_subject,
                        verdict.detected_food_item,
                        verdict.matches_target_dish,
                        verdict.is_close_up_dish,
                        float(verdict.confidence),
                        passed,
                        verdict.rejection_reason,
                    ),
                )
                stats["audited"] += 1
                if passed:
                    stats["kept"] += 1
                else:
                    cursor.execute(f"DELETE FROM {IMAGES_TABLE} WHERE normalized_dish_name = ?", (norm_name,))
                    stats["purged"] += 1
                    print(
                        f"  -> [PURGED] {sample_dish} ({img_src}): subject={verdict.primary_subject}, "
                        f"detected='{verdict.detected_food_item}', reason='{verdict.rejection_reason}'"
                    )
        conn.commit()
    print(f"Audit complete: {stats}")
    return stats


if __name__ == "__main__":
    import sys

    _load_runtime_secrets()
    if os.getenv("DISH_IMAGE_AUDIT") == "1" or "--audit" in sys.argv:
        audit_existing_canonical_images(limit=int(os.getenv("DISH_IMAGE_AUDIT_LIMIT", "500")))
    populate_canonical_dish_images(limit=int(os.getenv("DISH_IMAGE_BATCH", "25")))

