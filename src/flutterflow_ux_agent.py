import json, os, sys, time
from pathlib import Path
from dotenv import load_dotenv
from llm_router import generate_text, get_ranked_models
from flutterflow_skills import inspect_supabase_contract, read_flutterflow_spec

PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "flutterflow_ux_agent.md"


def load_system_prompt(path: Path = PROMPT_PATH) -> str:
    return path.read_text(encoding="utf-8").strip()


def generate_flutterflow_blueprint(
    goal: str = "Wire menu_items.image_url into get_nearby_swiper_feed and FlutterFlow dish components with null-safe fallback",
    contract: dict | None = None,
    spec_text: str | None = None,
) -> str:
    live_contract = contract if contract is not None else inspect_supabase_contract()
    live_spec = spec_text if spec_text is not None else read_flutterflow_spec()

    candidates = get_ranked_models(cursor=None)
    if env_model := os.getenv("FLUTTERFLOW_AGENT_MODEL", "").strip():
        candidates = [c for c in candidates if c["model_id"] == env_model] or [
            {"provider": "gemini", "model_id": env_model, "base_url": "", "api_key_env": "GEMINI_API_KEY"}
        ]
    if not candidates:
        raise RuntimeError("No active LLM models discovered for FlutterFlow UX agent.")

    system_prompt = load_system_prompt()
    user_prompt = (
        f"Goal: {goal}\n\n"
        f"=== Grounded FlutterFlow Spec ===\n{live_spec}\n\n"
        f"=== Live Supabase Contract ===\n```json\n{json.dumps(live_contract, indent=2)}\n```\n\n"
        "Generate a concise, concrete implementation blueprint with:\n"
        "1. Supabase SQL Migration (if needed)\n"
        "2. FlutterFlow Schema & Data Type Updates\n"
        "3. Exact Component & Page Binding Steps\n"
        "4. Null-Safe Image Fallback Custom Function (Dart)"
    )

    last_err: Exception | None = None
    for candidate in candidates[:5]:
        for attempt in range(2):
            try:
                return generate_text(candidate, system_prompt, user_prompt)
            except Exception as exc:
                last_err = exc
                if "429" in str(exc) or "RESOURCE_EXHAUSTED" in str(exc):
                    break
                time.sleep(0.5 * (2 ** attempt))
    raise last_err or RuntimeError("All candidate models failed.")


if __name__ == "__main__":
    load_dotenv()
    goal_arg = " ".join(sys.argv[1:]).strip() or (
        "Wire menu_items.image_url into get_nearby_swiper_feed and FlutterFlow dish components with null-safe fallback"
    )
    print(generate_flutterflow_blueprint(goal=goal_arg))