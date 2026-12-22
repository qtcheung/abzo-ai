import json, os, httpx, time, re, random, uuid
from dotenv import load_dotenv
from google import genai
from google.genai import types
from llm_router import CATALOG, SCHEMA, REGISTRY_TABLE, sync_model_registry, record_model_outcome, generate_text

BAKEOFF_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`model_bakeoff_results`"
LOG_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`menu_extraction_log`"

def ensure_bakeoff_table(cursor) -> None:
    cursor.execute (f""" 
        CREATE TABLE IF NOT EXISTS {BAKEOFF_TABLE} (
            run_id STRING,
            restaurant_id STRING,
            restaurant_name STRING,
            provider STRING,
            model_id STRING,
            verified_by_oracle BOOLEAN,
            items_count INT,
            latency_sec DOUBLE,
            source_url STRING,
            proposed_rules_json STRING,
            error_msg STRING,
            created_at TIMESTAMP
        ) USING DELTA
    """)

def select_bakeoff_candidates(cursor, max_models: int = 8) -> list[dict]:
    query = f"""
        SELECT provider, model_id, base_url, api_key_env, trials, successes, avg_latency_sec, win_score
        FROM {REGISTRY_TABLE}
        WHERE is_active = TRUE
    """
    cursor.execute(query)
    rows = cursor.fetchall()
    if not rows:
        return []

    cols = ["provider", "model_id", "base_url", "api_key_env", "trials", "successes", "avg_latency_sec", "win_score"]
    models = [dict(zip(cols, row)) for row in rows]

    untested = [m for m in models if (m["trials"] or 0) == 0]
    tested = [m for m in models if (m["trials"] or 0) > 0]

    explore_count = min(max_models // 2, len(untested))
    selected = []
    for m in random.sample(untested, explore_count):
        m["selection_reason"] = "EXPLORE: 0 prior trials — sampling untested free model"
        selected.append(m)
    selected_ids = {(m["provider"], m["model_id"]) for m in selected}

    exploit_count = max_models - len(selected)
    if exploit_count > 0 and tested:
        top_tested = sorted(tested, key=lambda m: m["win_score"] or 0.0, reverse=True)
        for rank, m in enumerate(top_tested[:exploit_count], start=1):
            wins = m["successes"] or 0
            trials = m["trials"] or 0
            lat = m["avg_latency_sec"] or 0.0
            m["selection_reason"] = f"EXPLOIT: rank #{rank} by win_score={m['win_score']:.1f} ({wins}/{trials} wins, {lat:.1f}s avg)"
            selected.append(m)
            selected_ids.add((m["provider"], m["model_id"]))

    if len(selected) < max_models:
        remaining = [m for m in untested if (m["provider"], m["model_id"]) not in selected_ids]
        for m in random.sample(remaining, min(max_models - len(selected), len(remaining))):
            m["selection_reason"] = "EXPLORE: backfilling open slot with untested model"
            selected.append(m)

    return selected
    
BAKEOFF_SYSTEM_PROMPT = """You are a menu-recovery agent fixing HTTP 403 / blocked restaurant websites.
Given a blocked restaurant and candidate search results / page excerpts, identify an accessible alternative menu URL (such as Yelp, DoorDash, UberEats, Grubhub, Toast, or a direct PDF menu) and extract grounded menu items.
Return ONLY valid JSON matching this exact schema:
{
  "source_url": "https://...",
  "items": [{"name": "Dish Name", "price": 12.99}],
  "proposed_rules": [{"rule_type": "domain_skip", "pattern": "example.com", "action_value": "prefer_aggregator", "reason": "403 blocked"}]
}
STRICT RULES:
1. "name" MUST be a plain JSON string (e.g., "Chicken Alfredo"), NEVER a nested object or dict.
2. "price" MUST be a positive number (e.g., 20.49), NOT a string with a "$" sign.
3. Extract at least 5 real dishes with prices that appear verbatim in the chosen source_url excerpt.
4. Do NOT pick a source_url that returned 403/404 or appears in Previous Model Failures.
"""

BLOCK_MARKERS = ("403 forbidden", "access denied", "just a moment...", "attention required! | cloudflare")
GENERIC_TOKENS = {"the", "and", "cafe", "restaurant", "kitchen", "bar", "grill", "bistro", "house", "food"}

def fetch_403_restaurants(cursor, limit: int = 5) -> list[dict]:
    cursor.execute(
        f"""
        SELECT DISTINCT
            source_restaurant_id AS restaurant_id,
            restaurant_name,
            '' AS address,
            '' AS website,
            status AS error_msg
        FROM {LOG_TABLE}
        WHERE LOWER(COALESCE(status, '')) LIKE ? OR status IN ('ERROR', 'NO_MENU')
        LIMIT ?
        """,
        ("%403%", limit),
    )
    cols = ("restaurant_id", "restaurant_name", "address", "website", "error_msg")
    return [dict(zip(cols, row)) for row in cursor.fetchall()]

def gather_restaurant_context(restaurant: dict) -> tuple[list[str], dict[str, str]]:
    from menu_agent import search_menu_urls, fetch_page_text

    query = f"{restaurant.get('restaurant_name', '')} {restaurant.get('address', '')} menu".strip()
    raw_results = search_menu_urls(restaurant.get("restaurant_name", ""), query) or []
    urls = [
        r["url"] if isinstance(r, dict) else str(r)
        for r in raw_results
        if (r.get("url") if isinstance(r, dict) else r)
    ]
    pages_by_url: dict[str, str] = {}
    for url in urls[:6]:
        txt = fetch_page_text(url) or ""
        if len(txt) >= 1500 and not any(m in txt.lower() for m in BLOCK_MARKERS):
            pages_by_url[url] = txt
        if len(pages_by_url) >= 3:
            break
    return urls, pages_by_url

def verify_recovery_fix(
    restaurant: dict,
    parsed_output: dict,
    cached_pages: dict[str, str] | None = None,
) -> tuple[bool, int, str]:
    source_url = (parsed_output.get("source_url") or "").strip()
    items = parsed_output.get("items") or []
    if not source_url.startswith("http") or len(items) < 3:
        return False, 0, "FAILED_ORACLE: missing valid source_url or fewer than 3 items"

    raw_text = (cached_pages or {}).get(source_url)
    if raw_text is None:
        from menu_agent import fetch_page_text
        fetched = fetch_page_text(source_url)
        raw_text = fetched.get("text", "") if isinstance(fetched, dict) else str(fetched or "")
    elif isinstance(raw_text, dict):
        raw_text = raw_text.get("text", "")

    page_text = re.sub(r"\s+", " ", raw_text.lower())

    if len(page_text) < 200 or any(m in page_text for m in BLOCK_MARKERS):
        return False, 0, "FAILED_ORACLE: source_url inaccessible or blocked"

    name_tokens = [
        t for t in re.findall(r"[a-z0-9]{3,}", (restaurant.get("restaurant_name") or "").lower())
        if t not in GENERIC_TOKENS
    ]
    if name_tokens and not any(tok in page_text for tok in name_tokens):
        return False, 0, "FAILED_ORACLE: restaurant name mismatch on source_url"

    matched_dishes = 0
    priced_dishes = 0
    for item in items:
        if not isinstance(item, dict):
            continue
        raw_name = item.get("name")
        if isinstance(raw_name, dict):
            raw_name = next((str(v) for v in raw_name.values() if isinstance(v, str)), "")
        elif not isinstance(raw_name, str):
            raw_name = str(raw_name or "")
        dish = re.sub(r"\s+", " ", raw_name.strip().lower())
        if len(dish) >= 3 and dish in page_text:
            matched_dishes += 1
        try:
            if float(str(item.get("price", 0)).replace("$", "").strip()) > 0:
                priced_dishes += 1
        except ValueError:
            pass

    if matched_dishes < 3 or priced_dishes < 2:
        return False, 0, f"FAILED_ORACLE: grounded={matched_dishes}, priced={priced_dishes}"

    return True, matched_dishes, ""


def evaluate_candidate(
    candidate: dict,
    restaurant: dict,
    prior_failures: list[str] | None = None,
    prefetched: tuple[list[str], dict[str, str]] | None = None,
) -> dict:
    failures = prior_failures or []
    failed_urls = {
        m.group(1) for f in failures if (m := re.search(r"tried '(https?://[^']+)'", f))
    }

    urls, pages_by_url = prefetched if prefetched is not None else gather_restaurant_context(restaurant)
    excerpts = [
        f"URL: {url}\nEXCERPT:\n{txt[:8000]}"
        for url, txt in pages_by_url.items()
        if url not in failed_urls
    ]

    failure_notes = (
        "\n".join(f"- {f}" for f in failures[-5:])
        if failures
        else "None yet — you are the first model attempting recovery."
    )

    user_prompt = (
        f"Restaurant: {restaurant.get('restaurant_name')}\n"
        f"Address: {restaurant.get('address')}\n"
        f"Blocked Website: {restaurant.get('website')} (Error: {restaurant.get('error_msg')})\n"
        f"Search URLs: {urls[:6]}\n\n"
        f"Previous Model Failures on This Restaurant (DO NOT repeat these mistakes):\n{failure_notes}\n\n"
        f"Accessible Page Excerpts:\n" + ("\n---\n".join(excerpts) if excerpts else "None fetched.")
    )

    start = time.perf_counter()
    try:
        raw = generate_text(candidate, BAKEOFF_SYSTEM_PROMPT, user_prompt)
        latency = round(time.perf_counter() - start, 3)
        cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw.strip(), flags=re.IGNORECASE)
        parsed = json.loads(cleaned)
        verified, items_count, oracle_err = verify_recovery_fix(restaurant, parsed, pages_by_url)
        return {
            "verified": verified,
            "items_count": items_count,
            "latency_sec": latency,
            "source_url": (parsed.get("source_url") or "")[:500],
            "proposed_rules_json": json.dumps(parsed.get("proposed_rules") or [])[:4000],
            "error_msg": oracle_err[:500],
            "is_fatal_404": False,
        }
    except Exception as exc:
        latency = round(time.perf_counter() - start, 3)
        err_str = str(exc)
        return {
            "verified": False,
            "items_count": 0,
            "latency_sec": latency,
            "source_url": "",
            "proposed_rules_json": "[]",
            "error_msg": err_str[:500],
            "is_fatal_404": "404" in err_str,
        }

def run_bakeoff(limit: int = 5, max_models: int = 8) -> None:
    from menu_agent import get_db_conn

    run_id = str(uuid.uuid4())
    conn_ctx = None
    for attempt in range(2):
        try:
            conn_ctx = get_db_conn()
        except Exception as exc:
            if attempt == 0 and "cannot create the resource" in str(exc).lower():
                print(f"Databricks SQL Warehouse waking up; retrying in 15s...")
                time.sleep(15)
                continue
            print(f"ACTION REQUIRED: Start up Databricks workspace/SQL Warehouse ({exc})")
            raise

    with conn_ctx as conn:
        with conn.cursor() as cursor:
            sync_model_registry(cursor)
            ensure_bakeoff_table(cursor)
            candidates = select_bakeoff_candidates(cursor, max_models=max_models)
            restaurants = fetch_403_restaurants(cursor, limit=limit)

            print(f"\n=== Bake-Off Run {run_id[:8]} | {len(candidates)} Models x {len(restaurants)} Blocked Restaurants ===")
            for c in candidates:
                print(f"  * [{c.get('selection_reason', 'ACTIVE')}] {c['provider']} / {c['model_id']}")

            insert_sql = f"""
                INSERT INTO {BAKEOFF_TABLE} (
                    run_id, restaurant_id, restaurant_name, provider, model_id,
                    verified_by_oracle, items_count, latency_sec, source_url,
                    proposed_rules_json, error_msg, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, current_timestamp())
            """

            for rest in restaurants:
                prefetched = gather_restaurant_context(rest)
                prior_failures: list[str] = []
                for cand in candidates:
                    res = evaluate_candidate(cand, rest, prior_failures, prefetched)
                    record_model_outcome(
                        cursor,
                        cand["provider"],
                        cand["model_id"],
                        success=res["verified"],
                        items_count=res["items_count"],
                        latency_sec=res["latency_sec"],
                        is_fatal_404=res["is_fatal_404"],
                    )
                    cursor.execute(
                        insert_sql,
                        (
                            run_id,
                            rest.get("restaurant_id"),
                            rest.get("restaurant_name"),
                            cand["provider"],
                            cand["model_id"],
                            res["verified"],
                            res["items_count"],
                            res["latency_sec"],
                            res["source_url"],
                            res["proposed_rules_json"],
                            res["error_msg"],
                        ),
                    )
                    outcome = f"PASS ({res['items_count']} items)" if res["verified"] else f"FAIL ({res['error_msg'][:55]})"
                    print(f"  [{rest.get('restaurant_name')}] {cand['provider']}/{cand['model_id']} -> {outcome} ({res['latency_sec']}s)", flush=True)

            from llm_router import get_ranked_models
            print("\n=== Self-Trained Model Leaderboard (llm_model_registry) ===")
            for rank, m in enumerate(get_ranked_models(cursor)[:10], start=1):
                role = "ACTIVE #1 (used by menu_agent)" if rank == 1 else f"Fallback #{rank}"
                print(f"#{rank:<2} {m['provider']:<11} {m['model_id']:<40} win_score={m['win_score']:>6.2f}  [{role}]")

if __name__ == "__main__":
    load_dotenv()
    run_bakeoff(
        limit=int(os.getenv("BAKEOFF_LIMIT", "3")),
        max_models=int(os.getenv("BAKEOFF_MODELS", "6")),
    )