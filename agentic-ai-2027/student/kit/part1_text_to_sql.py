"""Part I: ask questions in English, get guarded SQL and rows.

    python part1_text_to_sql.py "Give me sales per country for the year 2021"
    python part1_text_to_sql.py --interactive
    python part1_text_to_sql.py --insights 5          # Exercise 2: the LLM proposes questions

LLM:     --llm manual (default: copy-paste into any free chat) | canned (offline, NO model)
         | claude-cli | anthropic | gemini | mistral | openai-compatible | ollama | litellm
         Default = LLM_BACKEND in .env, else manual. Test it first: python check_llm.py
Backend: DATA_BACKEND in .env: duckdb (default, offline) | bigquery
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml
from dotenv import load_dotenv

from agentlab import config
from agentlab.llm import BACKENDS, LlmError, ManualLlm, default_backend, get_llm, label
from agentlab.sql_tools import schema_as_text
from agentlab.text_to_sql import ask, generate_questions

HERE = Path(__file__).resolve().parent


def show(out: dict, verbose: bool) -> None:
    print(f"\nQ: {out['question']}")
    if verbose:
        print("--- prompt sent to the LLM ---\n" + out["prompt"])
    print(f"SQL from the LLM: {out['sql']}")
    if out["status"] != "success":
        print(f"[{out['status'].upper()}] {out['error']}")
        return
    result = out["result"]
    print(f"SQL executed:     {out['sql_executed']}")
    print(" | ".join(result.columns))
    for row in result.rows[:20]:
        print(" | ".join(str(row[c]) for c in result.columns))
    # Say WHICH cut happened: the row cap of the guard (the answer is partial) or only the display.
    if result.truncated:
        print(f"... TRUNCATED by the row cap: {len(result.rows)} rows returned, the result has more")
    elif len(result.rows) > 20:
        print(f"... ({len(result.rows) - 20} more rows returned, not printed)")


def main() -> None:
    load_dotenv(HERE / ".env")
    ap = argparse.ArgumentParser(description="Text-to-SQL with guardrails")
    ap.add_argument("question", nargs="?")
    ap.add_argument("--llm", choices=BACKENDS, help="default: LLM_BACKEND in .env, else manual")
    ap.add_argument("--interactive", action="store_true")
    ap.add_argument("--insights", type=int, default=0, help="Exercise 2: generate N questions")
    ap.add_argument("--verbose", action="store_true", help="print the prompt")
    args = ap.parse_args()

    canned = yaml.safe_load((HERE / "evals" / "canned_answers.yaml").read_text())["answers"]
    name = args.llm or default_backend()
    try:
        llm = get_llm(name, canned)
    except LlmError as e:
        sys.exit(f"LLM not ready: {e}")
    if name == "canned":
        print("NOTE: --llm canned uses hand-written answers, not a model (offline demo).")
    elif isinstance(llm, ManualLlm):
        llm.planned = (1 + args.insights) if args.insights else (None if args.interactive else 1)
        print("NOTE: --llm manual = you copy each prompt into any chat and paste the answer back "
              f"({'1 paste per question' if args.interactive else f'{llm.planned} paste(s)'}; "
              "answers are cached in .llm_cache/).")
    else:
        print(f"LLM: {label(llm)}")
    backend, policy = config.make_backend("part1"), config.policy()
    schema = schema_as_text(backend, sorted(policy.allowed_datasets))

    try:
        if args.insights:
            questions = generate_questions(llm, schema, args.insights)
            for q in questions:
                show(ask(q, llm, backend, policy, schema), args.verbose)
        elif args.interactive:
            while (q := _read_question()):
                show(ask(q, llm, backend, policy, schema), args.verbose)
        else:
            show(ask(args.question or "Give me sales per country for the year 2021",
                     llm, backend, policy, schema), args.verbose)
    except LlmError as e:
        sys.exit(f"\nLLM error: {e}")


def _read_question() -> str:
    try:
        return input("\nYour question (empty to quit): ").strip()
    except EOFError:  # Ctrl-D, or the end of a scripted input
        return ""


if __name__ == "__main__":
    main()
