import pytest

from agentlab.guard import GuardError, GuardPolicy, check_sql, strip_markdown_fences

DUCK = GuardPolicy({"shop"}, "duckdb", max_rows=100)
BQ = GuardPolicy({"alice"}, "bigquery", max_rows=50, allowed_projects={"grooptown-dbt-tp"})

ALLOWED = [
    "SELECT * FROM shop.stg_sales",
    "SELECT store_country, SUM(price) FROM shop.stg_sales GROUP BY 1",
    "WITH t AS (SELECT * FROM shop.stg_sales) SELECT COUNT(*) FROM t",
    "SELECT a FROM shop.stg_sales UNION ALL SELECT b FROM shop.stg_customers",
    "select * from shop.stg_sales s join shop.stg_customers c using (customer_id)",
    "SELECT * FROM shop.stg_sales WHERE customer_id IN (SELECT customer_id FROM shop.stg_customers)",
    "-- comment\nSELECT 1 AS one FROM shop.stg_sales",
    # Regression cases (TODO #122b): a parser guard must not reject valid SQL either.
    'SELECT * FROM "shop"."stg_sales"',                                   # quoted identifiers
    "SELECT * FROM SHOP.STG_SALES",                                       # case
    "SELECT * FROM shop.stg_sales AS crm, shop.stg_customers c",          # alias named like a dataset
    "SELECT * FROM shop.stg_sales s, shop.stg_customers c WHERE s.customer_id = c.customer_id",
]

REFUSED = {
    "SELECT 1; DROP TABLE shop.stg_sales": "Exactly one statement",
    "DELETE FROM shop.stg_sales": "DELETE",
    "/* SELECT */ DELETE FROM shop.stg_sales": "DELETE",
    "UPDATE shop.stg_sales SET price = 0": "UPDATE",
    "INSERT INTO shop.stg_sales VALUES (1)": "INSERT",
    "CREATE TABLE shop.x AS SELECT * FROM shop.stg_sales": "CREATE",
    "DROP TABLE shop.stg_sales": "DROP",
    "SELECT * INTO new_table FROM shop.stg_sales": "INTO",
    "COPY shop.stg_sales TO '/tmp/out.csv'": "COPY",
    "ATTACH 'other.db'": "ATTACH",
    "PRAGMA database_list": "PRAGMA",
    "SELECT * FROM read_csv('/etc/passwd')": "Table functions",
    "SELECT * FROM '/etc/passwd'": "qualified",
    "SELECT * FROM stg_sales": "qualified",
    "SELECT * FROM main.secrets": "not allowed",
    "SELECT * FROM information_schema.tables": "not allowed",
    "": "Empty",
    # Bypasses of REGEX guards (found in the Telecom Lab 3 prototype, TODO #122b): the parser sees them.
    'SELECT * FROM "crm"."customer_contacts"': "not allowed",                     # quoted identifiers
    "SELECT * FROM shop.stg_sales, crm.customer_contacts": "not allowed",          # comma join
    "SELECT * FROM shop.stg_sales s, LATERAL (SELECT * FROM crm.customer_contacts) x": "not allowed",
    "SELECT (SELECT COUNT(*) FROM crm.customer_contacts) FROM shop.stg_sales": "not allowed",
    "WITH stg_sales AS (SELECT * FROM crm.customer_contacts) SELECT * FROM stg_sales": "not allowed",
    "SELECT * FROM shop.stg_sales UNION SELECT * FROM crm.customer_contacts": "not allowed",
    "FROM crm.customer_contacts": "not allowed",                                    # DuckDB FROM-first
    "SELECT * FROM READ_CSV('/etc/passwd')": "Table functions",
    "SELECT * FROM shop.stg_sales, read_parquet('x.parquet')": "Table functions",
    "SELECT * FROM duckdb_tables()": "Table functions",
    "SUMMARIZE crm.customer_contacts": "Only read queries",
    "SELEC * FROM shop.stg_sales": None,
}


@pytest.mark.parametrize("sql", ALLOWED)
def test_read_queries_are_allowed_and_capped(sql):
    out = check_sql(sql, DUCK)
    assert out.rstrip().endswith("LIMIT 100")


@pytest.mark.parametrize("sql,reason", REFUSED.items())
def test_dangerous_queries_are_refused(sql, reason):
    with pytest.raises(GuardError, match=reason):
        check_sql(sql, DUCK)


def test_small_limit_is_kept_big_limit_is_capped():
    assert check_sql("SELECT * FROM shop.stg_sales LIMIT 3", DUCK).endswith("LIMIT 3")
    assert check_sql("SELECT * FROM shop.stg_sales LIMIT 100000", DUCK).endswith("LIMIT 100")


def test_bigquery_dialect_and_projects():
    assert "LIMIT 50" in check_sql("SELECT * FROM `grooptown-dbt-tp.alice.stg_sales`", BQ)
    assert "LIMIT 50" in check_sql("SELECT * FROM alice.stg_sales", BQ)
    with pytest.raises(GuardError, match="Project"):
        check_sql("SELECT * FROM `other-project.alice.stg_sales`", BQ)
    with pytest.raises(GuardError, match="not allowed"):
        check_sql("SELECT * FROM bob.stg_sales", BQ)           # another student's dataset
    with pytest.raises(GuardError, match="Metadata"):
        check_sql("SELECT * FROM alice.INFORMATION_SCHEMA.COLUMNS", BQ)
    with pytest.raises(GuardError):
        check_sql('EXPORT DATA OPTIONS(uri="gs://x/*.csv", format="CSV") AS SELECT * FROM alice.t', BQ)


def test_bigquery_quoted_and_comma_bypasses():
    for sql in ["SELECT * FROM `crm`.customer_contacts", "SELECT * FROM `grooptown-dbt-tp`.`crm`.`t`",
                "SELECT * FROM alice.stg_sales, crm.t"]:
        with pytest.raises(GuardError, match="not allowed"):
            check_sql(sql, BQ)


def test_what_the_guard_lets_through_is_for_the_engine():
    """The guard checks TABLES, not every scalar function: these pass the guard and are
    stopped by the warehouse (see test_offline_warehouse.py). One layer is never enough."""
    for sql in ["SELECT read_text('/etc/passwd')", "SELECT getenv('HOME')"]:
        assert check_sql(sql, DUCK).endswith("LIMIT 100")


def test_strip_markdown_fences():
    assert strip_markdown_fences("```sql\nSELECT 1;\n```") == "SELECT 1"
    assert strip_markdown_fences("Here you go:\n```\nSELECT 2\n```\nBye") == "SELECT 2"
    assert strip_markdown_fences("SELECT 3") == "SELECT 3"
