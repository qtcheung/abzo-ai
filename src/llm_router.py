import os, httpx, time, re
from google import genai
from google.genai import types

def _clean_ident(val: str, default: str) -> str:
    clean = re.sub(r"[^\w]", "", val)
    return clean if clean else default

CATALOG = _clean_ident(os.getenv("DATABRICKS_CATALOG", "workspace"), "workspace")
SCHEMA = _clean_ident(os.getenv("DATABRICKS_SCHEMA", "dbt_tcheung"), "dbt_tcheung")
REGISTRY_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`llm_model_registry`"

def ensure_registry_table(cursor) -> None:
    cursor.execute (f""" 
        CREATE TABLE IF NOT EXISTS {REGISTRY_TABLE} (
            provider STRING,
            model_id STRING,
            base_url STRING,
            api_key_env STRING,
            is_active BOOLEAN,
            trials INT,
            successes INT,
            total_items INT,
            avg_latency_sec DOUBLE,
            consecutive_errors INT,
            win_score DOUBLE,
            updated_at TIMESTAMP
        ) USING DELTA
    """)

def _speed_rank(m: dict) -> tuple[int, float, str]:
    mid = m["model_id"].lower()
    ver_match = re.search(r"gemini-(\d+(?:\.\d+)?)", mid)
    ver = -float(ver_match.group(1)) if ver_match else 0.0
    if any(k in mid for k in ("thinking", "r1", "qwq", "405b", "70b", "pro")):
        return (3, ver, mid)
    if any(k in mid for k in ("lite", "8b", "instant", "mini")):
        return (0, ver, mid)
    if "flash" in mid:
        return (1, ver, mid)
    return (2, ver, mid)


def discover_gemini_models() -> list[dict]:
    discovered: list[dict] = []
    if gemini_key := os.getenv("GEMINI_API_KEY", "").strip():
        try:
            client = genai.Client(api_key=gemini_key)
            for m in client.models.list():
                actions = getattr(m, "supported_actions", None) or []
                name = getattr(m, "name", "").removeprefix("models/")
                if (
                    "generateContent" in actions
                    and name.startswith("gemini-")
                    and "flash" in name.lower()
                    and not any(x in name.lower() for x in ("embedding", "tts", "image", "audio", "veo", "imagen", "preview", "exp", "-001", "omni", "live"))
                ):
                    discovered.append({
                        "provider": "gemini",
                        "model_id": name,
                        "base_url": "",
                        "api_key_env": "GEMINI_API_KEY",
                    })
        except Exception:
            pass

    discovered.sort(key=_speed_rank)
    return discovered


def discover_live_models() -> list[dict]:
    discovered: list[dict] = []
    OPENROUTER_BASE="https://openrouter.ai"
    GROQ_BASE="https://api.groq.com"

    if openrouter_key := os.getenv("OPENROUTER_API_KEY", "").strip():
        try: 
            resp = httpx.get(
                OPENROUTER_BASE + "/api/v1/models",
                timeout=15.0,
            )
            resp.raise_for_status()
            for m in resp.json().get("data",[]):
                is_free = str((m.get("pricing") or {}).get("prompt", "")) == "0"
                has_tool = "tools" in (m.get("supported_parameters") or [])
                if is_free and has_tool and m.get("id"):
                    discovered.append({
                        "provider": "openrouter",
                        "model_id": m["id"],
                        "base_url":  OPENROUTER_BASE + "/api/v1",
                        "api_key_env": "OPENROUTER_API_KEY", 
                    })
        except Exception:
            pass

    if groq_key := os.getenv("GROQ_API_KEY", "").strip():
        try:
            resp = httpx.get(
                GROQ_BASE + "/openai/v1/models",
                headers={"Authorization": f"Bearer {groq_key}"},
                timeout=15.0,
            )
            resp.raise_for_status()
            for m in resp.json().get("data", []):
                model_id = m.get("id", "")
                if model_id and not any(x in model_id.lower() for x in ("whisper", "guard", "tts")):
                    discovered.append({
                        "provider": "groq",
                        "model_id": model_id,
                        "base_url": GROQ_BASE + "/openai/v1",
                        "api_key_env": "GROQ_API_KEY",
                    })
        except Exception:
            pass

    discovered.extend(discover_gemini_models())
    discovered.sort(key=_speed_rank)
    return discovered

def sync_model_registry(cursor) -> int:
    ensure_registry_table(cursor)
    models = discover_live_models()

    merge_sql = f"""
        MERGE INTO {REGISTRY_TABLE} AS target
        USING (
            SELECT CAST(? AS STRING) AS provider, 
                   CAST(? AS STRING) AS model_id,
                   CAST(? AS STRING) AS base_url,
                   CAST(? AS STRING) AS api_key_env
        ) AS src
        ON target.provider = src.provider AND target.model_id = src.model_id
        WHEN MATCHED THEN UPDATE SET
            base_url = src.base_url, 
            api_key_env = src.api_key_env, 
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            provider, model_id, base_url, api_key_env,
            is_active, trials, successes, total_items,
            avg_latency_sec, consecutive_errors, win_score, updated_at
        ) VALUES (
            src.provider, src.model_id, src.base_url, src.api_key_env,
            TRUE, 0, 0, 0,
            0.0, 0, 50.0, current_timestamp()
        )
    """
    for m in models:
        cursor.execute(merge_sql, (m["provider"], m["model_id"], m["base_url"], m["api_key_env"]))

    active_providers = sorted({m["provider"] for m in models})
    for prov in active_providers:
        live_ids = [m["model_id"] for m in models if m["provider"] == prov]
        placeholders = ", ".join(["?"] * len(live_ids))
        cursor.execute(
            f"UPDATE {REGISTRY_TABLE} SET is_active = FALSE, updated_at = current_timestamp() "
            f"WHERE provider = ? AND model_id NOT IN ({placeholders})",
            (prov, *live_ids),
        )

    return len(models)    

def get_ranked_models(cursor=None) -> list[dict]:
    if cursor is None:
        return discover_live_models()

    select_sql = f"""
        SELECT provider, model_id, base_url, api_key_env, win_score
        FROM {REGISTRY_TABLE}
        WHERE is_active = TRUE
        ORDER BY win_score DESC, avg_latency_sec ASC
    """

    cursor.execute(select_sql)
    rows = cursor.fetchall()
    if not rows:
        sync_model_registry(cursor)
        cursor.execute(select_sql)
        rows = cursor.fetchall()
    return [
        {
            "provider" : r[0],
            "model_id" : r[1],
            "base_url" : r[2],
            "api_key_env" : r[3],
            "win_score" : r[4],
        }
        for r in  rows
    ]

def record_model_outcome(
        cursor,
        provider: str,
        model_id: str,
        success: bool,
        items_count: int,
        latency_sec: float,
        is_fatal_404: bool = False,
) -> None:
    cursor.execute(
        f"""
        SELECT trials, successes, total_items, avg_latency_sec, consecutive_errors
        FROM {REGISTRY_TABLE}
        WHERE provider = ? AND model_id = ?
        """,
        (provider, model_id),
    )
    row = cursor.fetchone()
    if not row:
        return

    trials, successes, total_items, avg_latency, consecutive_errors = row
    new_trials = (trials or 0) + 1
    new_successes = (successes or 0) + (1 if success else 0)
    new_items = (total_items or 0) + max(0, items_count)
    new_latency = (((avg_latency or 0.0) * (trials or 0)) + latency_sec) / new_trials
    new_errors = 0 if success else ((consecutive_errors or 0) + 1)
    still_active = False if (is_fatal_404 or new_errors >= 3) else True
    new_win_score = ((new_successes + 1.0) / (new_trials + 2.0)) * 100.0 - (new_latency * 0.5)

    cursor.execute(
        f"""
        UPDATE {REGISTRY_TABLE}
        SET is_active = ?,
            trials = ?,
            successes = ?,
            total_items = ?,
            avg_latency_sec = ?,
            consecutive_errors = ?,
            win_score = ?,
            updated_at = current_timestamp()
        WHERE provider = ? AND model_id = ?
        """,
        (
            still_active,
            new_trials,
            new_successes,
            new_items,
            new_latency,
            new_errors,
            new_win_score,
            provider,
            model_id,
        ),
    )

def generate_text(candidate: dict, system_prompt: str, user_prompt: str) -> str:
    api_key = os.getenv(candidate["api_key_env"],"").strip()
    if not api_key:
        raise ValueError(f"Missing API key env var: {candidate['api_key_env']}")
    if candidate["provider"] == "gemini":
        client = genai.Client(
            api_key=api_key, 
            http_options=types.HttpOptions(
                timeout=15_000,
                retry_options=types.HttpRetryOptions(attempts=1),
            ),
        )
        cfg_kwargs = {
            "system_instruction": system_prompt,
            "temperature": 0.1,
            "max_output_tokens": 1500,
        }
        if "lite" not in candidate["model_id"].lower():
            cfg_kwargs["thinking_config"] = types.ThinkingConfig(thinking_budget=0)

        response = client.models.generate_content(
            model=candidate["model_id"],
            contents=user_prompt,
            config=types.GenerateContentConfig(**cfg_kwargs),
        )
        return (response.text or "").strip()

    for attempt in range(2):
        resp = httpx.post(
            f"{candidate['base_url']}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": candidate["model_id"],
                "temperature": 0.1,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
            },
            timeout=15.0,
        )
        if resp.status_code in (429, 500, 502, 503, 504) and attempt == 0:
            time.sleep(2 ** attempt)
            continue
        resp.raise_for_status()
        return (resp.json()["choices"][0]["message"]["content"] or "").strip()

    
def bootstrap_registry():
    from menu_agent import get_db_conn

    with get_db_conn() as conn:
        with conn.cursor() as cursor:
            sync_model_registry(cursor)