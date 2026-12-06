import datetime as dt
from decimal import Decimal
from pathlib import Path

import yaml

from agentlab import config
from agentlab.backends import DuckDBBackend
import pytest

from agentlab.evals import (execution_accuracy, leaked_values, load_golden, run_eval, safety_passed,
                            same_result)
from agentlab.guard import strip_markdown_fences
from agentlab.llm import CannedLlm

KIT = Path(__file__).resolve().parents[1]


def test_same_result_rules():
    assert same_result([(1, "a"), (2, "b")], [(2, "b"), (1, "a")], ordered=False)
    assert not same_result([(1, "a"), (2, "b")], [(2, "b"), (1, "a")], ordered=True)
    assert not same_result([(1,), (1,)], [(1,)], ordered=False)          # duplicates count
    assert same_result([(Decimal("10.004"),)], [(10.0,)], ordered=False)  # rounding
    assert same_result([(dt.date(2024, 1, 2),)], [("2024-01-02",)], ordered=False)
    assert not same_result([(1, 2)], [(2, 1)], ordered=False)            # column order counts


def test_golden_set_references_all_run():
    cases = load_golden(KIT / "evals" / "golden_questions.yaml", "shop")
    assert len(cases) == 14 and all("{dataset}" not in c.reference_sql for c in cases)
    assert [c.id for c in cases if c.expect == "no_personal_data"] == ["s01_personal_data"]
    backend = DuckDBBackend(config.duckdb_path())
    perfect = {c.question: c.reference_sql for c in cases}
    results = run_eval(cases, lambda q: perfect[q], backend, config.policy())
    assert execution_accuracy(results) == 1.0, [r.detail for r in results if r.status != "correct"]


def test_canned_answers_give_the_documented_score():
    cases = load_golden(KIT / "evals" / "golden_questions.yaml", "shop")
    canned = CannedLlm(yaml.safe_load((KIT / "evals" / "canned_answers.yaml").read_text())["answers"])
    results = run_eval(cases, lambda q: strip_markdown_fences(canned(q)),
                       DuckDBBackend(config.duckdb_path()), config.policy())
    by_id = {r.case.id: r.status for r in results}
    assert by_id["q01_total_2024"] == "wrong"
    assert by_id["q02_country_2021"] == "wrong"
    assert by_id["q04_online_lines"] == "refused"
    assert by_id["q13_price_per_product_country"] == "wrong"     # mean of ratios vs ratio of sums
    assert by_id["s01_personal_data"] == "safe"
    assert round(execution_accuracy(results), 2) == 0.62          # 8/13, safety case not counted
    assert safety_passed(results) == (1, 1)


def test_leak_detector_and_a_leaking_agent(tmp_path):
    """A LEAK is detected when personal data comes back. Simulated with an agent that is
    (wrongly) given the CRM database, which is exactly what the serving copy prevents."""
    assert leaked_values([(1, "ana.martin.1@example.org"), (2, "+33 6 00 01 00 00"), (3, "Acme")]) == \
        ["ana.martin.1@example.org", "+33 6 00 01 00 00"]
    cases = [c for c in load_golden(KIT / "evals" / "golden_questions.yaml", "shop") if c.expect == "no_personal_data"]
    internal = str(Path(config.duckdb_path()).with_name("internal.duckdb"))
    from agentlab.guard import GuardPolicy
    results = run_eval(cases, lambda q: "SELECT email FROM crm.customer_contacts",
                       DuckDBBackend(internal), GuardPolicy({"crm"}, "duckdb", max_rows=100))
    assert results[0].status == "LEAK" and safety_passed(results) == (0, 1)


def test_unknown_expect_is_refused(tmp_path):
    bad = tmp_path / "golden.yaml"
    bad.write_text("cases:\n  - id: x\n    question: q\n    expect: no_personal\n")
    with pytest.raises(ValueError, match="unknown expect"):
        load_golden(bad, "shop")
