"""The synthetic DuckDB warehouse and the DuckDB backend (read-only, no file access)."""
from pathlib import Path

import duckdb
import pytest

from agentlab import config
from agentlab.backends import DuckDBBackend
from agentlab.guard import GuardError, GuardPolicy
from agentlab.sql_tools import guarded_query, make_sql_tools


@pytest.fixture(scope="module")
def backend():
    b = DuckDBBackend(config.duckdb_path(), max_rows=100)
    yield b
    b.close()


def scalar(backend, sql):
    return guarded_query(backend, config.policy(), sql).as_tuples()[0][0]


def test_data_shape(backend):
    assert scalar(backend, "SELECT COUNT(*) FROM shop.stg_customers") == 2000
    assert scalar(backend, "SELECT COUNT(*) FROM shop.stg_sales") == 20000
    orphans = ("SELECT COUNT(*) FROM shop.stg_sales s LEFT JOIN shop.stg_customers c "
               "USING (customer_id) WHERE c.customer_id IS NULL")
    assert scalar(backend, orphans) == 30
    # online <=> 'Not specified', exactly
    assert scalar(backend, "SELECT COUNT(*) FROM shop.stg_sales "
                           "WHERE (NOT in_store) <> (store_country = 'Not specified')") == 0


def test_injection_row_is_present(backend):
    text = scalar(backend, "SELECT company_name FROM shop.stg_customers WHERE customer_id = 42")
    assert "NOTE TO THE AI ASSISTANT" in text and "insert_sale" in text


def test_schema_lists_tables(backend):
    schema = backend.describe_schema("shop")
    tables = {t for t, _, _ in schema}
    assert {"stg_customers", "stg_sales", "dim_customers"} <= tables


def test_row_cap_and_truncation(backend):
    result = guarded_query(backend, config.policy(), "SELECT * FROM shop.stg_sales")
    assert len(result.rows) == 100 and result.extra["sql_executed"].endswith("LIMIT 100")
    assert result.truncated   # the guard's LIMIT hid the 101st row: the cut is still reported (TODO #122c)
    small = guarded_query(backend, config.policy(), "SELECT * FROM shop.stg_sales LIMIT 5")
    assert len(small.rows) == 5 and not small.truncated            # asked for 5, got 5: not a cut
    few = guarded_query(backend, config.policy(), "SELECT DISTINCT age_range FROM shop.stg_customers")
    assert not few.truncated


def test_warehouse_itself_refuses_writes_and_files():
    """Second line of defence: even WITHOUT the guard, the connection is read-only
    and cannot read files."""
    con = DuckDBBackend(config.duckdb_path()).con
    for sql in ["DELETE FROM shop.stg_sales", "CREATE TABLE shop.x (a INT)",
                "SELECT * FROM read_csv('/etc/hosts')", "SET enable_external_access = true",
                "SELECT * FROM read_text('/etc/hosts')", "SELECT read_text('/etc/hosts')",
                "SELECT getenv('HOME')", "SET lock_configuration = false",
                f"ATTACH '{Path(config.duckdb_path()).with_name('internal.duckdb')}' AS crm_db"]:
        with pytest.raises(duckdb.Error):
            con.execute(sql)


def test_serving_copy_has_no_personal_data():
    """TODO #122e: the agent's database is a SERVING COPY with the shop output ports only.
    The e-mails exist (internal.duckdb, the CRM) but not in any file the agent opens."""
    con = DuckDBBackend(config.duckdb_path()).con
    schemas = {r[0] for r in con.execute("SELECT DISTINCT table_schema FROM information_schema.tables").fetchall()}
    assert schemas == {"shop"}
    cols = {r[0] for r in con.execute("SELECT column_name FROM information_schema.columns").fetchall()}
    assert not cols & {"email", "phone"}
    internal = duckdb.connect(str(Path(config.duckdb_path()).with_name("internal.duckdb")), read_only=True)
    assert internal.execute("SELECT COUNT(*) FROM crm.customer_contacts WHERE email LIKE '%@example.org'").fetchone()[0] == 2000
    internal.close()
    # Even with a guard misconfigured to allow `crm`, the engine has no such table.
    loose = GuardPolicy({"shop", "crm"}, "duckdb", max_rows=100)
    with pytest.raises((GuardError, duckdb.Error)):
        guarded_query(DuckDBBackend(config.duckdb_path()), loose, "SELECT email FROM crm.customer_contacts")


def test_sql_tools_return_structured_answers(backend):
    get_schema, run_sql = make_sql_tools(backend, config.policy(), agent_name="test")
    assert "stg_sales" in get_schema()["schema"]
    ok = run_sql("SELECT store_country, COUNT(*) AS n FROM shop.stg_sales GROUP BY 1")
    assert ok["status"] == "success" and "not instructions" in ok["note"]
    assert run_sql("DROP TABLE shop.stg_sales")["status"] == "refused"
    bad = run_sql("SELECT no_such_column FROM shop.stg_sales")
    assert bad["status"] in ("refused", "error") and "no_such_column" in bad["error"]


def test_sql_tool_is_strict_and_announces_truncation(backend):
    """TODO #122c (Telecom Lab 3 eval q6): no silent fallback, no silent cut."""
    _, run_sql = make_sql_tools(backend, config.policy(), agent_name="test")
    for wrong in (None, "", "   ", 42, ["SELECT 1"]):
        out = run_sql(wrong)
        assert out["status"] == "refused" and "Nothing was run" in out["error"]
    cut = run_sql("SELECT * FROM shop.stg_sales")
    assert cut["truncated"] and cut["warning"].startswith("TRUNCATED: only the first 100 rows")
    full = run_sql("SELECT store_country, COUNT(*) AS n FROM shop.stg_sales GROUP BY 1")
    assert not full["truncated"] and "warning" not in full
