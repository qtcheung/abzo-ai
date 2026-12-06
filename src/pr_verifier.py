import os, sys, time
from dotenv import load_dotenv
from pathlib import Path
from llm_router import get_ranked_models, generate_text

PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "pr_verifier.md"


def load_system_prompt(path: Path = PROMPT_PATH) -> str:
    return path.read_text(encoding="utf-8").strip()


def review_diff(diff_text: str) -> str:
    if not diff_text or not diff_text.strip():
        return "## Verdict: APPROVE\n\nNo changes detected."

    candidates = get_ranked_models(cursor=None)
    if env_model := os.getenv("PR_VERIFIER_MODEL", "").strip():
        candidates = [c for c in candidates if c["model_id"] == env_model] or [
            {"provider": "gemini", "model_id": env_model, "base_url": "", "api_key_env": "GEMINI_API_KEY"}
        ]

    if not candidates:
        raise RuntimeError("No active LLM models discovered for PR verification.")

    system_prompt = load_system_prompt()
    user_prompt = f"Review the following Git pull request diff:\n\n```diff\n{diff_text[:60_000]}\n```"
    last_err = None

    for candidate in candidates[:6]:
        print(f"[pr_verifier] Calling {candidate['model_id']}...", file=sys.stderr, flush=True)
        for attempt in range(2):
            try:
                return generate_text(candidate, system_prompt, user_prompt)
            except Exception as exc:
                last_err = exc
                if "429" in str(exc) or "RESOURCE_EXHAUSTED" in str(exc):
                    break
                time.sleep(0.5 * (2 ** attempt))

    raise last_err


if __name__ == "__main__":
    load_dotenv()
    diff_text = sys.stdin.read()
    verdict = review_diff(diff_text)
    print(verdict)
    if "## Verdict: REQUEST_CHANGES" in verdict:
        sys.exit(1)
