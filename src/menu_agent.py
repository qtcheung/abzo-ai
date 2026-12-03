from urllib.parse import urljoin,urlparse
import os, json, uuid, httpx, time, hashlib
from pathlib import Path
from datetime import datetime, timezone
from bs4 import BeautifulSoup
from ddgs import DDGS
from dotenv import load_dotenv
from pydantic import BaseModel
from google import genai
from google.genai import types
from kafka_producer import MenuKafkaProducer
from google.genai.errors import ServerError, ClientError
from databricks import sql
from databricks.sdk.core import Config
from io import BytesIO
from pypdf import PdfReader
from typing import Literal

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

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
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        os.environ.setdefault("STORAGE_MODE", "s3")
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        for key in SECRET_KEYS:
            if not os.getenv(key):
                os.environ[key] = w.dbutils.secrets.get(scope=scope, key=key)

load_runtime_secrets()

class PlaybookRule(BaseModel):
    rule_type: Literal["block_domain", "query_template", "extraction_rule"]
    rule_value: str
    reason: str

playbook = {"blocked_domains": set(), "query_templates": [], "extraction_rules": []} 

def is_blocked_url(url: str) -> bool:
    if not url:
        return False
    host = urlparse(url).netloc.lower().removeprefix("www.")
    return any(host == d or host.endswith(f".{d}") for d in playbook["blocked_domains"])

def load_playbook ():
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            query = f"""
                    CREATE TABLE IF NOT EXISTS workspace.dbt_tcheung.agent_playbook (
                        rule_type STRING, 
                        rule_value STRING, 
                        reason STRING, 
                        created_at TIMESTAMP
                    )
                    """
            cursor.execute(query)
        conn.commit()
        
        with conn.cursor() as cursor:
            query = f"""
                    SELECT rule_type, rule_value 
                    FROM workspace.dbt_tcheung.agent_playbook
                    """
            cursor.execute(query)
            rows = cursor.fetchall()
            playbook["blocked_domains"].clear()
            playbook["query_templates"].clear()
            playbook["extraction_rules"].clear()

            for r_type, r_val in rows:
                if r_type == 'block_domain' and r_val:
                    playbook['blocked_domains'].add(r_val.lower().removeprefix("www."))
                elif r_type == 'query_template' and r_val:
                    playbook['query_templates'].append(r_val)
                elif r_type == 'extraction_rule' and r_val:
                    playbook['extraction_rules'].append(r_val)
        conn.commit()

def register_playbook_rule (rule_type: str, rule_value: str, reason: str) -> str:
    """Save a new reusable rule to the permanent Delta playbook so future searches and scrapes
    automatically apply it without code changes.

    Args:
        rule_type: Must be one of 'block_domain', 'query_template', or 'extraction_rule'.
        rule_value:
            - For 'block_domain': the root domain to skip (e.g., 'wikipedia.org', 'yelp.com').
            - For 'query_template': a reusable search pattern with {name} and {city} placeholders
              (e.g., '"{name}" {city} restaurant menu').
            - For 'extraction_rule': a concise scraping tactic learned from a failure
              (e.g., 'When homepage returns 403, search for PDF menus or online ordering subpages').
        reason: Short explanation of why this rule was created.
    """
    validated = PlaybookRule(rule_type=rule_type, rule_value=rule_value.strip(), reason=reason[:200])
    
    raw = validated.rule_value
    domain = urlparse(raw).netloc if "://" in raw else raw
    domain = domain.lower().removeprefix("www.")

    if validated.rule_type == "block_domain":
        clean_val = domain
        playbook["blocked_domains"].add(clean_val)
    elif validated.rule_type == "query_template":
        clean_val = validated.rule_value
        if clean_val not in playbook["query_templates"]:
            playbook["query_templates"].append(clean_val)
    elif validated.rule_type == "extraction_rule":
        clean_val = validated.rule_value
        if clean_val not in playbook["extraction_rules"]:
            playbook["extraction_rules"].append(clean_val)

    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            query = f"""
                    INSERT INTO workspace.dbt_tcheung.agent_playbook VALUES (?,?,?,?)

                    """
            params = [validated.rule_type, clean_val, validated.reason, datetime.now(timezone.utc).isoformat()]
            cursor.execute(query,params)
    print(f"  -> Agent authored [{validated.rule_type}] rule: {clean_val}")
    return f"Saved {validated.rule_type} rule: {clean_val}"


class MenuItem(BaseModel):
    dish_name: str
    category: str
    description: str | None = None
    price: float | None = None

class MenuExtractionResult(BaseModel):
    menu_found: bool
    source_url: str | None = None
    items: list[MenuItem] = []                

def _extract_city_state(address: str) -> str:
    parts = [p.strip() for p in (address or "").split(",") if p.strip()]
    if parts and parts[-1].upper() in ("USA", "UNITED STATES"):
        parts.pop()
    if len(parts) >= 2:
        state_tokens = parts[-1].split()
        state = state_tokens[0] if state_tokens and len(state_tokens[0]) == 2 else ""
        city = parts[-2]
        return f"{city} {state}".strip()
    return (address or "").strip()


def search_menu_urls(restaurant_name: str, search_query: str, address: str = "") -> list[dict]:
    """Search the web for a restaurant's menu page URLs using a targeted search query.
    Craft `search_query` using the restaurant name, city/state (omit street number and ZIP),
    and keywords like 'restaurant menu' or 'menu prices'. If no menu URLs are returned,
    call this tool again with a broader query."""

    city_state = _extract_city_state(address)
    print(f"  -> Searching: {search_query} (city={city_state or 'none'})")
    
    try:
        raw_results = []
        queries = [q for q in [search_query.strip()] if q]
        for tpl in playbook["query_templates"][:2]:
            rendered = tpl.replace("{name}",restaurant_name).replace("{city}",city_state).strip()
            if rendered and rendered not in queries:
                queries.append(rendered)
        for fallback in (
            f"{restaurant_name} {city_state} restaurant menu".strip(),
            f"{restaurant_name} {city_state} menu prices".strip(),
        ):
            if len(queries) < 3 and fallback not in queries:
                queries.append(fallback)

        for q in queries:
            try:
                raw_results.extend(DDGS().text(q,max_results=5))
                time.sleep(2.0)
            except Exception as e:
                print(f"  -> Query warning ({q}): {e}")
        
        priority_urls = ("menuweb.menu","allmenus.com","menuwithprice.com")
        seen_urls = set()
        cleaned = []
        for r in raw_results:
            url = r.get("href","")
            if not url or url in seen_urls or is_blocked_url(url):
                continue
            seen_urls.add(url)
            cleaned.append({"title":r.get("title"),"url": r.get("href"),"snippet": r.get("body")})
        print(f"  -> Search returned {len(cleaned)} URLs: {[c['url'] for c in cleaned]}")
        return sorted(cleaned, key=lambda item: next(
            (i for i, d in enumerate(priority_urls) if d in item["url"].lower()), 
             len(priority_urls),
             ),
        )[:6]
    except Exception as e:
        print(f"  -> Search error: {e}")
        return [{"error": str(e)}]

def _parse_html(html: str, base_url: str) -> tuple[list[str], str]:
    soup = BeautifulSoup(html, "html.parser")
    base_host = urlparse(base_url).netloc.lower().removeprefix("www.")
    order_hosts = ("squareup.com", "chownow.com", "clover.com")

    menu_links = []
    for a in soup.find_all("a", href=True):
        full_url = urljoin(base_url, a["href"])
        if not full_url.startswith("http") or is_blocked_url(full_url):
            continue
        link_host = urlparse(full_url).netloc.lower().removeprefix("www.")
        same_site = link_host == base_host or link_host.endswith(f".{base_host}")
        is_order_platform = any(link_host == d or link_host.endswith(f".{d}") for d in order_hosts)
        label = f"{a.get_text(' ', strip=True)} {a['href']}".lower()

        if (same_site or is_order_platform) and any(
            kw in label for kw in ("menu", "food", "dinner", "lunch", "order")
        ) and full_url not in menu_links:
            menu_links.append(full_url)

    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    clean_text = soup.get_text(separator="\n", strip=True)
    return menu_links, clean_text

def fetch_page_text(url: str) -> dict:
    """Fetch a webpage URL and return its readable text along with any candidate menu subpage links."""
    if is_blocked_url(url):
        return {"url": url, "error": "Blocked URLS", "menu_links": [], "text": ""}
    js_agg = ("menuweb.menu","allmenus.com","menuwithprice.com")
    if any(agg in url.lower() for agg in js_agg):
        rendered_html = fetch_with_playwright(url)
        if rendered_html:
            menu_links, clean_text = _parse_html(rendered_html, url)
            return {"url": url, "menu_links": menu_links[:10], "text": clean_text[:30000]}
    print(f" -> Fetching: {url}")
    try:
        resp = httpx.get(url,follow_redirects=True, timeout=15.0,headers={"User-Agent":"Mozilla/5.0"})
        resp.raise_for_status()
        content_type = resp.headers.get("content-type", "").lower()
        if str(resp.url).lower().endswith(".pdf") or "application/pdf" in content_type:
            reader = PdfReader(BytesIO(resp.content))
            pdf_text = "\n".join(page.extract_text() or "" for page in reader.pages).strip()
            if len(pdf_text) < 200 and len(resp.content) <= 10 * 1024 * 1024:
                ocr_resp = generate_retry(
                    genai.Client(),
                    [
                        types.Part.from_bytes(data=resp.content, mime_type="application/pdf"),
                        "Transcribe every menu item, category, description, and price shown in this PDF menu verbatim.",
                    ],
                    types.GenerateContentConfig(temperature=0.0),
                )
                pdf_text = (ocr_resp.text or "").strip()
            print(f"    -> Got {len(pdf_text)} chars from PDF {resp.url}")
            return {"url": str(resp.url), "menu_links": [], "text": pdf_text[:45000]}

        menu_links, clean_text = _parse_html(resp.text, str(resp.url))
        
        if len(clean_text) < 800:
            rendered_html = fetch_with_playwright(str(resp.url))
            if rendered_html:
                pw_links, pw_text = _parse_html(rendered_html, str(resp.url))
                if len(pw_text) >= 800:
                    menu_links, clean_text = pw_links, pw_text
        print(f"    -> Got {len(clean_text)} chars from {resp.url}")
        return {"url": str(resp.url), "menu_links": menu_links[:10], "text": clean_text[:30000]}
    except Exception as e:
        rendered_html = fetch_with_playwright(url)
        print(f"    -> Error on {url}: {e}")
        if rendered_html:
            menu_links, clean_text = _parse_html(rendered_html, url)
            if len(clean_text) >= 800:
                return {"url": url, "menu_links": menu_links[:10], "text": clean_text[:30000]}     
        err_msg = str(e)
        if ("403" in err_msg or "429" in err_msg) and not any(agg in url.lower() for agg in js_agg):
            register_playbook_rule("block_domain", url, f"HTTP block: {err_msg[:120]}")

        return {"url": url, "error": str(e), "menu_links": [], "text": ""} 

def generate_retry (client: genai.Client, contents: str|list, config: types.GenerateContentConfig):
    models = ["gemini-3.5-flash-lite", "gemini-3.8-flash"]
    last_error = None
    for model_name in models:
        for attempt in range(1,4):
            try:
                return client.models.generate_content(model=model_name, contents=contents, config=config)
            except (ServerError, ClientError) as e:
                last_error = e
                if getattr(e,"code", None) == 429:
                    print (f"429 RPM quota hit on {model_name}, sleeping 45s...")
                    time.sleep(45)
                    continue
                elif getattr(e,"code", None) in (400, 404):
                    raise
                wait = 5 * attempt
                print (f"503 spike on {model_name} (attempt {attempt}/3), waiting {wait}s...")
                time.sleep(wait)
    raise last_error

def extract_menu (client: genai.Client, system_prompt: str, restaurant: dict, max_rounds: int = 3) -> MenuExtractionResult:
    if is_blocked_url(restaurant.get("website") or ""):
        restaurant["website"] = None

    attempt_history = []
    for round_num in range(1, max_rounds + 1):
        print(f"  -> Learning Round {round_num}/{max_rounds} for {restaurant['name']}...")
        user_prompt = (
            f"Extract the menu for this restaurant:\n{json.dumps(restaurant, indent=2)}\n\n"
            f"Learned extraction rules: {playbook['extraction_rules'] or ['None yet']}\n"
            f"Blocked domains to skip: {sorted(playbook['blocked_domains'])[:40]}\n"
            f"Previous failed attempts on this restaurant: {attempt_history or ['First attempt']}\n"
        "Instructions: Do NOT repeat failed queries/URLs. Call register_playbook_rule to block non-menu/403 domains "
        "and save reusable query_template or extraction_rule tactics whenever you crack a tough site."
    )
    
        tool_resp = generate_retry (client, user_prompt,
        types.GenerateContentConfig(
            system_instruction=system_prompt, 
            tools=[search_menu_urls, fetch_page_text, register_playbook_rule],
            automatic_function_calling=types.AutomaticFunctionCallingConfig(
                maximum_remote_calls=8 
            ),
            temperature=0.15 * (round_num - 1),
            ),
        )
        print(f"  -> Pass 1 summary: {(tool_resp.text or '')[:400]}")
        time.sleep(5)
        history = list(tool_resp.automatic_function_calling_history or [])
        if history and tool_resp.candidates:
            history.append(tool_resp.candidates[0].content)
        else:
            history = [user_prompt, tool_resp.text or ""]
        history.append("Convert the extracted menu findings into the required JSON schema.")
        structured_resp = generate_retry(
            client, 
            history,
            types.GenerateContentConfig(
                system_instruction=system_prompt,
                response_mime_type="application/json", 
                response_schema=MenuExtractionResult, 
                temperature=0.0
            )
  )
        result = MenuExtractionResult.model_validate_json(structured_resp.text)
        if result.menu_found and result.items:
            return result

        attempt_history.append(f"Round {round_num} found 0 items (source_url={result.source_url})")
        time.sleep(2)

    return MenuExtractionResult(menu_found=False, source_url=None, items=[])

def publish_menu (producer: MenuKafkaProducer, restaurant: dict, result: MenuExtractionResult) -> int:
    if not result.menu_found or not result.items:
        print(f"No verifiable menu found for {restaurant['name']}.")
        return 0

    for item in result.items:
        raw_key = f"{restaurant['source_restaurant_id']}:{item.dish_name.strip().lower()}"
        dish_id = f"ai_{hashlib.sha256(raw_key.encode('utf-8')).hexdigest()[:16]}"
        payload = {
            "id": dish_id, 
            "restaurant_id": restaurant["source_restaurant_id"], 
            "restaurant_name": restaurant["name"], 
            "source": "gemini_menu_agent", 
            "source_url": result.source_url, 
            "dish_name": item.dish_name, 
            "category": item.category, 
            "description": item.description, 
            "price": item.price, 
            "extracted_at": datetime.now(timezone.utc).isoformat()
        }
        producer.publish_event(
    topic="raw_menu_items_events", 
    key=payload["id"], 
    payload=payload
    )
    producer.flush()
    return len(result.items)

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


def fetch_unscraped_restaurants(limit: int = 10) -> list[dict]:
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            query = f"""WITH distinct_restaurants AS (
                    SELECT
                        COALESCE(raw_payload:id::STRING, raw_payload:source_restaurant_id::STRING) AS source_restaurant_id,
                        COALESCE(raw_payload:displayName:text::STRING, raw_payload:name::STRING) AS name,
                        COALESCE(raw_payload:formattedAddress::STRING, raw_payload:location:formatted_address::STRING, raw_payload:address::STRING) AS address,
                        COALESCE(raw_payload:primaryTypeDisplayName:text::STRING, raw_payload:primaryType::STRING, raw_payload:cuisine::STRING) AS cuisine,
                        COALESCE(raw_payload:websiteUri::STRING, raw_payload:website::STRING) AS website
                    FROM workspace.dbt_tcheung.bronze_restaurants
                    WHERE COALESCE(raw_payload:id::STRING, raw_payload:source_restaurant_id::STRING) IS NOT NULL
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY COALESCE(raw_payload:id::STRING, raw_payload:source_restaurant_id::STRING)
                        ORDER BY ingested_at DESC
                    ) = 1
                )
                SELECT r.*
                FROM distinct_restaurants r
                LEFT ANTI JOIN workspace.dbt_tcheung.bronze_menu_items m
                    ON r.source_restaurant_id = m.raw_payload:restaurant_id::STRING
                LEFT ANTI JOIN workspace.dbt_tcheung.menu_extraction_log l
                    ON r.source_restaurant_id = l.source_restaurant_id
                    AND l.status IN ('SUCCESS', 'NO_MENU')
                ORDER BY r.source_restaurant_id
                LIMIT {limit}
                """
            cursor.execute(query)
            rows = cursor.fetchall()
            cols = [desc[0] for desc in cursor.description]
            return [dict(zip(cols, row)) for row in rows]

def log_extraction_attempt (restaurant_id: str, restaurant_name: str, status: str, dish_count: int) -> None:
    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            query = f"""
                       INSERT INTO workspace.dbt_tcheung.menu_extraction_log 
                       VALUES (?, ?, ?, ?, current_timestamp())
                    """
            cursor.execute(query, (restaurant_id, restaurant_name, status, dish_count))
        conn.commit()
    print(f"Logged {status} ({dish_count} dishes) for {restaurant_name} in menu_extraction_log")

playwright_calls = 0

def fetch_with_playwright(url: str) -> str:
    if not PLAYWRIGHT_AVAILABLE:
        return ""
    global playwright_calls
    if playwright_calls >= 2 or is_blocked_url(url):
        return ""
    playwright_calls += 1
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=True, 
                args=["--disable-blink-features=AutomationControlled"],
                )
            try:
                context = browser.new_context(
                    user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
                )
                page = context.new_page()
                page.route("**/*", lambda route: route.abort() if route.request.resource_type in ("image","stylesheet","font","media") else route.continue_())
                page.goto(url, wait_until="domcontentloaded", timeout=12000)
                page.wait_for_timeout(1500)
                return page.content()
            finally:
                    browser.close()
    except Exception:
        return ""

    

if __name__ == "__main__":
    base_dir = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
    prompt_path = base_dir / "prompts" / "menu_extractor.md"
    if not prompt_path.exists():
        prompt_path = base_dir.parent / "prompts" / "menu_extractor.md"
    system_prompt = prompt_path.read_text(encoding="utf-8")
    client = genai.Client(http_options=types.HttpOptions(timeout=15000)) 
    producer = MenuKafkaProducer()
    load_playbook()
    print(f"Loaded playbook: {len(playbook['blocked_domains'])} blocked domains, {len(playbook['query_templates'])} query templates, {len(playbook['extraction_rules'])} extraction rules.")
    restaurants = fetch_unscraped_restaurants(limit=5)
    print(f"Found {len(restaurants)} unscraped restaurants.")
    for idx, restaurant in enumerate(restaurants, start=1):
        playwright_calls = 0
        print (f"[{idx}/{len(restaurants)}] Extracting menu for {restaurant['name']}...")
        try:
            result = extract_menu(client, system_prompt, restaurant) 
            publish_count = publish_menu(producer, restaurant, result)
            print (result.menu_found,publish_count)
            status = "SUCCESS" if publish_count > 0 else "NO_MENU"
            log_extraction_attempt(restaurant["source_restaurant_id"], restaurant["name"], status, publish_count)
        except Exception as e:
            print(f"Failed for {restaurant['name']}: {e}")
            log_extraction_attempt(restaurant["source_restaurant_id"], restaurant["name"], "ERROR", 0)
        time.sleep(10)


    