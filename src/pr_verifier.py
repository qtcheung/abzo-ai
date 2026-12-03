import os, sys
from dotenv import load_dotenv
from pathlib import Path
from google import genai
from google.genai import types

PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "pr_verifier.md"

def load_system_prompt(path: Path = PROMPT_PATH) -> str:
    return path.read_text(encoding="utf-8").strip()

def review_diff(diff_text: str) -> str:
    if not diff_text or not diff_text.strip():
        return "## Verdict: APPROVE\n\nNo changes detected."
    else:
        client = genai.Client(api_key=os.environ["GEMINI_API_KEY"].strip())
        response = client.models.generate_content(
            model=os.getenv("PR_VERIFIER_MODEL", "gemini-3.5-flash-lite"),
            contents=f"Review the following Git pull request diff:\n\n```diff\n{diff_text[:60_000]}\n```",
            config=types.GenerateContentConfig(
                system_instruction=load_system_prompt(),
                temperature=0.1,
            ),
        )
        return (response.text or "").strip()

if __name__ == "__main__":
    load_dotenv()
    diff_text = sys.stdin.read()
    verdict = review_diff(diff_text)
    print(verdict)
    if "## Verdict: REQUEST_CHANGES" in verdict: 
        sys.exit(1)