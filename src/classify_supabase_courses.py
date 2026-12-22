import json
import os
import re
import httpx
from dotenv import load_dotenv
from llm_router import generate_text, get_ranked_models

SYSTEM_PROMPT = (
    "You are a precise restaurant menu classifier. Return ONLY a valid JSON array of objects: "
    '[{"dish_name": "...", "course_type": "..."}]. '
    "Allowed course_type values: 'main', 'appetizer', 'dessert', 'drink', 'side'.\n"
    "Rules:\n"
    "- 'main': entrees, burgers, sandwiches (including Grilled Cheese), full salads (Caesar Salad unless Side), pasta, noodles, tacos, burritos, pizza, steaks, chicken/seafood plates, combos.\n"
    "- 'appetizer': starters, shareables, nachos, wings, egg rolls, dumplings, calamari, chips & salsa.\n"
    "- 'dessert': cakes, sweet pies (not pot pie), ice cream, gelato, brownies, cookies, churros, cheesecake, tiramisu.\n"
    "- 'drink': coffee, tea, boba, lemonade, soda, juice, milk, smoothies, shakes, beer/wine/cocktails.\n"
    "- 'side': french fries, onion rings, steamed rice, side salads, garlic bread, coleslaw, mashed potatoes, beans."
)

def _extract_json_array(raw: str) -> list[dict]:
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", (raw or "").strip(), flags=re.IGNORECASE)
    match = re.search(r"\[.*\]", cleaned, flags=re.DOTALL)
    if not match:
        return []
    return json.loads(match.group(0))

def classify_supabase_menu_courses(batch_size: int = 50) -> int:
    load_dotenv()
    sb_url = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
    sb_key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", os.getenv("SUPABASE_KEY", "")).strip()
    if not sb_url or not sb_key:
        raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required")

    headers = {
        "apikey": sb_key,
        "Authorization": f"Bearer {sb_key}",
        "Content-Type": "application/json",
        "Prefer": "return=minimal",
    }

    rows = []
    offset = 0
    while True:
        resp = httpx.get(
            f"{sb_url}/rest/v1/menu_items",
            headers=headers,
            params={
                "select": "dish_name,category,description",
                "course_classified": "eq.false",
                "limit": "1000",
                "offset": str(offset),
            },
            timeout=20.0,
        )
        resp.raise_for_status()
        page = resp.json()
        if not page:
            break
        rows.extend(page)
        offset += len(page)

    unique_dishes: dict[str, tuple[str, str]] = {}
    for r in rows:
        d = (r.get("dish_name") or "").strip()
        c = (r.get("category") or "").strip()
        desc = (r.get("description") or "").strip()
        if d and d not in unique_dishes:
            unique_dishes[d] = (c, desc)

    items_list = [(d, c, desc) for d, (c, desc) in unique_dishes.items()]
    print(f"Found {len(items_list)} unclassified unique dish names across {len(rows)} rows.")

    models = get_ranked_models()
    if not models:
        raise RuntimeError("No LLM models available in llm_router.get_ranked_models()")

    valid_courses = {"main", "appetizer", "dessert", "drink", "side"}
    total_batches = (len(items_list) + batch_size - 1) // batch_size
    updated_groups = 0

    for i in range(0, len(items_list), batch_size):
        chunk = items_list[i : i + batch_size]
        user_prompt = "\n".join(
            f"- dish={d!r} | category={c!r} | desc={desc[:80]!r}"
            for d, c, desc in chunk
        )
        batch_done = False
        for m_cfg in models:
            model_label = m_cfg.get("model_id", "unknown")
            try:
                raw_text = generate_text(m_cfg, SYSTEM_PROMPT, user_prompt)
                parsed = _extract_json_array(raw_text)
                batch_updated = 0
                for item in parsed:
                    d_name = (item.get("dish_name") or "").strip()
                    c_type = (item.get("course_type") or "").strip().lower()
                    if d_name and c_type in valid_courses:
                        patch_resp = httpx.patch(
                            f"{sb_url}/rest/v1/menu_items",
                            headers=headers,
                            params={"dish_name": f"eq.{d_name}"},
                            json={"course_type": c_type, "course_classified": True},
                            timeout=15.0,
                        )
                        if patch_resp.status_code in (200, 204):
                            batch_updated += 1
                            updated_groups += 1
                print(f"  -> Batch {i // batch_size + 1}/{total_batches} [{model_label}]: updated {batch_updated} dishes")
                batch_done = True
                break
            except Exception as e:
                continue
        if not batch_done:
            print(f"  -> Batch {i // batch_size + 1}/{total_batches} skipped after trying all models")

    print(f"Done! Updated {updated_groups} unique dishes in Supabase.")
    return updated_groups

if __name__ == "__main__":
    classify_supabase_menu_courses()
