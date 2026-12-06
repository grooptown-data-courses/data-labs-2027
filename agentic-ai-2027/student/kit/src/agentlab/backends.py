"""Warehouse backends behind one small interface.

    backend.dialect                  -> "bigquery" | "duckdb"
    backend.describe_schema(dataset) -> list of (table, column, type)
    backend.dry_run(sql)             -> estimated bytes (refuses non-SELECT)
    backend.run(sql)                 -> QueryResult(columns, rows, ...)

`BigQueryBackend` is the real one (it needs GCP). `DuckDBBackend` runs the
same TP fully offline on a local file built by `data/make_offline_db.py`.
Both apply the warehouse-side guardrails, which hold even when the SQL guard
(guard.py) is bypassed or buggy:
  * BigQuery: dry run first (statement type + estimated bytes), then
    `maximum_bytes_billed` on the real job and `max_results` on the result;
  * DuckDB: read-only connection, external file access disabled, EXPLAIN as
    the "dry run", fetchmany(max_rows).
"""
from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from typing import Any

from .guard import GuardError


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[dict[str, Any]]
    truncated: bool = False
    bytes_processed: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def as_tuples(self) -> list[tuple]:
        return [tuple(r[c] for c in self.columns) for r in self.rows]


# --------------------------------------------------------------------------- BigQuery
class BigQueryBackend:
    """Guarded access to BigQuery with google-cloud-bigquery 3.x.

    `client` is a `google.cloud.bigquery.Client` (or a fake in the tests).
    """

    dialect = "bigquery"

    def __init__(self, client, *, max_bytes_billed: int = 1_000_000_000,
                 max_rows: int = 100, labels: dict[str, str] | None = None):
        self.client = client
        self.max_bytes_billed = max_bytes_billed
        self.max_rows = max_rows
        self.labels = labels or {}

    def describe_schema(self, dataset: str) -> list[tuple[str, str, str]]:
        # `dataset` comes from our configuration (ALLOWED_DATASETS), never from the LLM.
        from google.cloud import bigquery
        sql = (f"SELECT table_name, column_name, data_type "
               f"FROM `{dataset}`.INFORMATION_SCHEMA.COLUMNS "
               f"ORDER BY table_name, ordinal_position")
        job = self.client.query(sql, job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=self.max_bytes_billed, labels=self.labels))
        return [(r["table_name"], r["column_name"], r["data_type"]) for r in job.result()]

    def dry_run(self, sql: str) -> int:
        """Validate the query without running it. Returns the estimated bytes."""
        from google.cloud import bigquery
        job = self.client.query(sql, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, labels=self.labels))
        # BigQuery itself tells us the statement type: second opinion after guard.py.
        if job.statement_type != "SELECT":
            raise GuardError(f"BigQuery says this is a {job.statement_type} statement; only SELECT is allowed.")
        estimated = int(job.total_bytes_processed or 0)
        if estimated > self.max_bytes_billed:
            raise GuardError(f"Query would scan {estimated:,} bytes, above the cap of "
                             f"{self.max_bytes_billed:,}. Add filters or select fewer columns.")
        return estimated

    def run(self, sql: str) -> QueryResult:
        from google.cloud import bigquery
        estimated = self.dry_run(sql)
        job = self.client.query(sql, job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=self.max_bytes_billed,   # enforced by BigQuery, not by us
            labels=self.labels))
        # The 2025 bug: `for row, index in results[0:20]`. A RowIterator is not
        # sliceable and yields Row objects, not tuples. Ask for max_rows + 1 rows
        # to know if the result was truncated.
        row_iter = job.result(max_results=self.max_rows + 1)
        rows = [dict(row.items()) for row in row_iter]
        columns = [f.name for f in (row_iter.schema or [])] or (list(rows[0]) if rows else [])
        return QueryResult(columns=columns, rows=rows[: self.max_rows],
                           truncated=len(rows) > self.max_rows,
                           bytes_processed=getattr(job, "total_bytes_processed", None) or estimated)


# --------------------------------------------------------------------------- DuckDB
class DuckDBBackend:
    """Offline backend: a local DuckDB file opened read-only."""

    dialect = "duckdb"

    def __init__(self, path: str, *, max_rows: int = 100):
        import duckdb
        self.path = path
        self.max_rows = max_rows
        # read_only: no write can succeed, whatever the SQL says.
        # enable_external_access=False: read_csv('/etc/passwd'), ATTACH, COPY TO ... fail.
        # lock_configuration: a query cannot switch these settings back on.
        self.con = duckdb.connect(path, read_only=True, config={
            "enable_external_access": False,
            "lock_configuration": True,
        })

    def describe_schema(self, dataset: str) -> list[tuple[str, str, str]]:
        rows = self.con.execute(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = ? ORDER BY table_name, ordinal_position", [dataset]).fetchall()
        return [tuple(r) for r in rows]

    def dry_run(self, sql: str) -> int:
        """EXPLAIN plans the query without running it (DuckDB has no byte estimate)."""
        import duckdb
        try:
            self.con.execute("EXPLAIN " + sql)
        except duckdb.Error as e:
            raise GuardError(f"Query rejected by the planner: {str(e)[:200]}") from e
        return 0

    def run(self, sql: str) -> QueryResult:
        self.dry_run(sql)
        cur = self.con.execute(sql)
        columns = [d[0] for d in cur.description]
        fetched = cur.fetchmany(self.max_rows + 1)
        rows = [dict(zip(columns, r)) for r in fetched]
        return QueryResult(columns=columns, rows=rows[: self.max_rows],
                           truncated=len(rows) > self.max_rows)

    def close(self) -> None:
        self.con.close()


def first_rows(iterable, n: int) -> list:
    """Generic fix for 'results[0:20]' on any iterator."""
    return list(itertools.islice(iterable, n))
