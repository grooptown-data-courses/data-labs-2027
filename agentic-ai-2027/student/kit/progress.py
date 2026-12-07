"""Your progress through the lab: one line per TODO of the kit, then a % and a bar.

    python progress.py          (from kit/, venv active)

Read-only: it runs the offline tests of each step with pytest (no cache written, no network, no key) and prints
✓ when all the tests of that step pass, ✗ with what to do otherwise. The explained answers are in ../ANSWERS.md,
to open after you tried. Your evaluation numbers (EX with your own LLM) are printed by run_evals.py, not here.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass

# (part, step, test file, what to do when it is not green yet)
STEPS = [
    ("I", "guard rules 3-4", "tests/test_guard.py",
     "TODO (guard-rules) in src/agentlab/guard.py: Rule 3 walks the tree, Rule 4 checks every exp.Table"),
    ("I", "text-to-SQL plumbing", "tests/test_text_to_sql.py", "Part I worked example: read text_to_sql.ask"),
    ("I", "offline warehouse + truncation", "tests/test_offline_warehouse.py",
     "the run_sql tool and its TRUNCATED warning (backends.py, sql_tools.py)"),
    ("2", "same_result (evaluation)", "tests/test_evals.py",
     "TODO (same-result) in src/agentlab/evals.py: normalise, list if ordered, Counter otherwise"),
    ("II", "contract rules", "tests/test_ingestion.py",
     "TODO (contract-rules) in src/agentlab/ingestion.py: sale_date range, store_country"),
    ("II", "the three ADK agents", "tests/test_adk_agents.py", "green once the contract rules pass; then run python demo_offline_agents.py"),
]


def run(test_file: str) -> tuple[int, int, str]:
    """(passed, total, short error) for one test file."""
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", test_file],
                       cwd=HERE, capture_output=True, text=True)
    tail = (p.stdout.strip().splitlines() or [""])[-1]
    counts = {k: int(n) for n, k in re.findall(r"(\d+) (passed|failed|error|errors)", tail)}
    passed = counts.get("passed", 0)
    total = passed + counts.get("failed", 0) + counts.get("error", 0) + counts.get("errors", 0)
    return passed, total, "" if total else (tail or p.stderr.strip()[-200:])


def main() -> int:
    done = 0
    print("Agentic AI lab: your progress (offline tests of each step)\n")
    for part, step, test_file, todo in STEPS:
        passed, total, err = run(test_file)
        good = total > 0 and passed == total
        done += good
        tests = f"{passed}/{total} tests" if total else f"tests did not run ({err})"
        print(f"  {'✓' if good else '✗'} Part {part:<3} {step:<32} {tests}" + ("" if good else f"  -> {todo}"))
    pct = round(100 * done / len(STEPS))
    print(f"\nProgress: {done} / {len(STEPS)} steps ({pct}%) " + "█" * round(30 * pct / 100)
          + "░" * (30 - round(30 * pct / 100)))
    if pct == 100:
        print("All steps green. Now: python run_evals.py with your own LLM, without and with --context.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
