"""SQL guardrail for LLM-generated queries.

The model is not trusted: every query it writes goes through `check_sql`
before it reaches the warehouse. The rules are an allow-list, not a deny-list:

1. the text parses, and it is exactly ONE statement;
2. the statement is a read query (SELECT, WITH ... SELECT, UNION ...);
3. no write or admin node appears anywhere in the tree (INSERT, DELETE,
   CREATE, DROP, SELECT ... INTO, COPY, EXPORT DATA, ATTACH, PRAGMA ...);
4. every table is a plain table name qualified by an ALLOWED dataset
   (no file paths, no table functions such as read_csv, no other dataset);
5. the result is capped with LIMIT <= max_rows.

A regex on the word "SELECT" is NOT enough: "SELECT 1; DROP TABLE t",
"/* SELECT */ DELETE ...", "SELECT * INTO new_t ..." all start or contain it.

This is only ONE layer. The warehouse must still enforce read-only access
(identity + permissions) and a byte cap: see backends.py and README.md.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp

# Node types that must never appear in an agent query. getattr keeps the list
# robust if a sqlglot release renames one of them.
_FORBIDDEN_NAMES = [
    "Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter",
    "TruncateTable", "Command", "Copy", "Export", "Attach", "Detach",
    "Pragma", "Into", "Grant", "Revoke", "Set", "Use", "LoadData",
]
FORBIDDEN_NODES = tuple(
    getattr(exp, name) for name in _FORBIDDEN_NAMES if hasattr(exp, name)
)


class GuardError(ValueError):
    """Raised when a query is refused. The message is safe to show to the LLM."""


@dataclass
class GuardPolicy:
    allowed_datasets: set[str]
    dialect: str = "bigquery"          # "bigquery" or "duckdb"
    max_rows: int = 100
    allowed_projects: set[str] = field(default_factory=set)  # empty = any


def check_sql(sql: str, policy: GuardPolicy) -> str:
    """Return a safe, LIMIT-capped version of `sql`, or raise GuardError."""
    if not sql or not sql.strip():
        raise GuardError("Empty query.")
    try:
        statements = [s for s in sqlglot.parse(sql, read=policy.dialect) if s is not None]
    except sqlglot.errors.ParseError as e:
        raise GuardError(f"The query does not parse: {str(e)[:200]}") from e

    # Rule 1: exactly one statement.
    if len(statements) != 1:
        raise GuardError(f"Exactly one statement is allowed, got {len(statements)}.")
    tree = statements[0]

    # Rule 2 (worked example): the root must be a read query.
    if not isinstance(tree, exp.Query):
        raise GuardError(f"Only read queries are allowed, got {type(tree).__name__.upper()}.")

    # TODO (guard-rules): Rule 3: walk the tree, refuse any FORBIDDEN_NODES (think SELECT ... INTO). Rule 4: every exp.Table must be <allowed dataset>.<table> or a CTE name; refuse table functions (table.this is not an exp.Identifier), INFORMATION_SCHEMA and other projects. Run: pytest tests/test_guard.py

    # Rule 5: cap the number of rows returned.
    limit = tree.args.get("limit")
    current = None
    if isinstance(limit, exp.Limit) and isinstance(limit.expression, exp.Literal):
        try:
            current = int(limit.expression.this)
        except ValueError:
            current = None
    if current is None or current > policy.max_rows:
        tree = tree.limit(policy.max_rows)

    return tree.sql(dialect=policy.dialect)


def strip_markdown_fences(text: str) -> str:
    """LLMs often wrap SQL in ```sql fences: keep only the code."""
    text = text.strip()
    if "```" in text:
        parts = text.split("```")
        # the code is the first fenced block: parts[1]
        code = parts[1] if len(parts) >= 3 else parts[-1]
        if code.lower().startswith("sql"):
            code = code[3:]
        text = code
    return text.strip().rstrip(";").strip()
