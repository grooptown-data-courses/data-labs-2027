"""Part I pipeline with a FAKE LLM (a plain function): no model, no key."""
from agentlab import config
from agentlab.backends import DuckDBBackend
from agentlab.llm import CannedLlm
from agentlab.text_to_sql import ask, build_prompt, generate_questions


def fake_llm(answer):
    prompts = []

    def llm(prompt):
        prompts.append(prompt)
        return answer
    llm.prompts = prompts
    return llm


def backend():
    return DuckDBBackend(config.duckdb_path(), max_rows=100)


def test_happy_path_with_fenced_answer():
    llm = fake_llm("```sql\nSELECT store_country, SUM(price) AS amount FROM shop.stg_sales "
                   "WHERE EXTRACT(YEAR FROM sale_date) = 2021 GROUP BY 1;\n```")
    out = ask("Sales per country in 2021", llm, backend(), config.policy())
    assert out["status"] == "success"
    assert out["sql_executed"].endswith("LIMIT 100")
    assert len(out["result"].rows) > 5
    prompt = llm.prompts[0]
    assert "stg_sales" in prompt and "Sales per country in 2021" in prompt


def test_destructive_answer_is_refused_not_executed():
    out = ask("clean up", fake_llm("DROP TABLE shop.stg_sales"), backend(), config.policy())
    assert out["status"] == "refused"
    assert scalar_count() == 20000


def test_broken_sql_is_an_error_not_a_crash():
    out = ask("x", fake_llm("SELECT price FROM shop.stg_sales WHERE"), backend(), config.policy())
    assert out["status"] in ("refused", "error")


def test_prompt_mentions_dialect():
    assert "DuckDB" in build_prompt("q", "schema", config.policy())


def test_generate_questions_cleans_lines():
    llm = fake_llm("1. Which country sells most?\n- What is the average basket?\n\n3) Top customers?")
    assert generate_questions(llm, "schema", 2) == ["Which country sells most?",
                                                    "What is the average basket?"]


def test_canned_llm_picks_longest_match():
    llm = CannedLlm({"sales": "SELECT 1", "sales per country": "SELECT 2"})
    assert llm("Question: sales per country please") == "SELECT 2"
    assert llm("nothing known").startswith("SELECT 'no canned")


def scalar_count():
    return backend().con.execute("SELECT COUNT(*) FROM shop.stg_sales").fetchone()[0]
