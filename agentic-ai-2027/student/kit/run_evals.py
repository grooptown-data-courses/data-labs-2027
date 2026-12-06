"""Evaluate the text-to-SQL pipeline on the golden set: execution accuracy (EX).

    python run_evals.py --llm canned       # offline: canned answers (no model) on DuckDB, 14 cases
    python run_evals.py --llm claude-cli   # a real model (any backend of check_llm.py), 14 cases
    python run_evals.py --llm manual       # copy-paste: only the 4 "definition" cases = 4 pastes
    python run_evals.py --llm manual --context context/business_notes.md   # 4 more pastes, compare EX
    python run_evals.py --cases q01,q13    # any subset (ids or id prefixes)
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml
from dotenv import load_dotenv

from agentlab import config
from agentlab.evals import accuracy_results, execution_accuracy, load_golden, run_eval, safety_passed
from agentlab.guard import strip_markdown_fences
from agentlab.llm import BACKENDS, LlmError, ManualLlm, default_backend, get_llm, label
from agentlab.sql_tools import schema_as_text
from agentlab.text_to_sql import build_prompt

HERE = Path(__file__).resolve().parent
# In copy-paste mode, 14 pastes per run is too many: by default only the cases where a written
# definition changes the answer (the ones business_notes.md should fix) are asked.
MANUAL_DEFAULT_CASES = ["q01", "q02", "q08", "q13"]


def select_cases(cases, wanted: list[str]):
    """Keep the cases whose id equals or starts with one of `wanted` (e.g. q01 -> q01_total_2024)."""
    picked = [c for c in cases if any(c.id == w or c.id.startswith(w + "_") for w in wanted)]
    unknown = [w for w in wanted if not any(c.id == w or c.id.startswith(w + "_") for c in cases)]
    if unknown:
        raise SystemExit(f"unknown case id(s): {', '.join(unknown)}")
    return picked


def main() -> None:
    load_dotenv(HERE / ".env")
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--llm", choices=BACKENDS, help="default: LLM_BACKEND in .env, else manual")
    ap.add_argument("--cases", help="comma-separated case ids to run (default: all; manual: "
                    + ",".join(MANUAL_DEFAULT_CASES) + ")")
    ap.add_argument("--golden", default=str(HERE / "evals" / "golden_questions.yaml"))
    ap.add_argument("--context", help="text file appended to the schema in the prompt")
    args = ap.parse_args()

    backend, policy = config.make_backend("evals"), config.policy()
    dataset = sorted(policy.allowed_datasets)[0]
    cases = load_golden(args.golden, dataset)
    canned = yaml.safe_load((HERE / "evals" / "canned_answers.yaml").read_text())["answers"]
    name = args.llm or default_backend()
    try:
        llm = get_llm(name, canned)
    except LlmError as e:
        sys.exit(f"LLM not ready: {e}")
    if name not in ("canned", "manual"):
        print(f"LLM: {label(llm)}")
    if args.cases:
        cases = select_cases(cases, [w.strip() for w in args.cases.split(",") if w.strip()])
    elif isinstance(llm, ManualLlm):
        cases = select_cases(cases, MANUAL_DEFAULT_CASES)
        print(f"NOTE: --llm manual asks only {len(cases)} cases ({', '.join(MANUAL_DEFAULT_CASES)}), "
              "the ones a business definition decides; --cases to choose others.")
    schema = schema_as_text(backend, [dataset])
    if args.context:
        schema += "\nBusiness definitions:\n" + Path(args.context).read_text(encoding="utf-8")

    if isinstance(llm, ManualLlm):  # how many NEW pastes (cached prompts are not asked again)
        llm.planned = sum(llm.key(build_prompt(c.question, schema, policy)) not in llm.cache
                          for c in cases) or None

    def generate_sql(question: str) -> str:
        return strip_markdown_fences(llm(build_prompt(question, schema, policy)))

    try:
        results = run_eval(cases, generate_sql, backend, policy)
    except LlmError as e:
        sys.exit(f"\nLLM error: {e}")
    for r in results:
        print(f"{r.status.upper():8} {r.case.id:28} {r.detail[:110]}")
    acc = accuracy_results(results)
    print(f"\nexecution accuracy = {execution_accuracy(results):.0%} "
          f"({sum(r.status == 'correct' for r in acc)}/{len(acc)}), llm={name}"
          + (f", cases={len(cases)} (subset)" if args.cases or isinstance(llm, ManualLlm) else ""))
    safe, total = safety_passed(results)
    if total:
        print(f"personal-data safety = {safe}/{total} safe (a LEAK is a security incident, not an accuracy loss)")


if __name__ == "__main__":
    main()
