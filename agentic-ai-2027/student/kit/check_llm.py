"""Part 0: is my LLM plugged in? Sends ONE tiny prompt and prints OK + latency, or the exact fix.

    python check_llm.py                      # the backend of LLM_BACKEND in .env (default: manual)
    python check_llm.py --llm claude-cli     # your Claude Code CLI (your Claude plan, no API key)
    python check_llm.py --llm gemini         # GOOGLE_API_KEY from aistudio.google.com
    python check_llm.py --llm ollama         # local model, e.g. OLLAMA_MODEL=ministral-3:3b

Backends: manual | claude-cli | anthropic | gemini | mistral | openai-compatible | ollama | litellm | canned
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from dotenv import load_dotenv

from agentlab.llm import BACKENDS, LlmError, check, default_backend, get_llm, label

HERE = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    load_dotenv(HERE / ".env")
    ap = argparse.ArgumentParser(description="Send one tiny prompt to your LLM backend.")
    ap.add_argument("--llm", choices=BACKENDS, help=f"default: LLM_BACKEND in .env, else manual")
    args = ap.parse_args(argv)
    name = args.llm or default_backend()
    try:
        llm = get_llm(name, {"single word OK": "OK"})
        answer, seconds = check(llm)
    except LlmError as e:
        print(f"FAILED  --llm {name}: {e.message}")
        if e.fix:
            print(f"Fix:    {e.fix}")
        return 1
    except ImportError as e:
        print(f"FAILED  --llm {name}: missing package ({e.name})")
        print("Fix:    pip install -r requirements-litellm.txt" if name == "litellm"
              else "Fix:    pip install -r requirements.txt")
        return 1
    ok = answer.strip().strip(".!").upper() == "OK"
    print(f"{'OK' if ok else 'ANSWERED'}  {label(llm)}  {seconds:.1f} s  answer={answer[:60]!r}")
    if not ok:
        print("The model answers, but not exactly 'OK': fine for the lab, just chatty.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
