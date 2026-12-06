"""BigQueryBackend against a FAKE client: no network. The RowIterator is the REAL class
from google-cloud-bigquery, fed with a first page, so the rows are real Row objects."""
import pytest
from google.cloud import bigquery
from google.cloud.bigquery.table import RowIterator

from agentlab.backends import BigQueryBackend
from agentlab.guard import GuardError

SCHEMA = [bigquery.SchemaField("store_country", "STRING"), bigquery.SchemaField("amount", "INTEGER")]


def real_row_iterator(rows, max_results=None):
    page = {"rows": [{"f": [{"v": c}, {"v": str(a)}]} for c, a in rows], "totalRows": str(len(rows))}
    return RowIterator(client=None, api_request=None, path=None, schema=SCHEMA,
                       first_page_response=page, max_results=max_results)


class FakeJob:
    def __init__(self, statement_type="SELECT", total_bytes_processed=1234, rows=()):
        self.statement_type = statement_type
        self.total_bytes_processed = total_bytes_processed
        self._rows = rows

    def result(self, max_results=None):
        return real_row_iterator(self._rows, max_results)


class FakeClient:
    def __init__(self, statement_type="SELECT", estimated_bytes=1234, rows=()):
        self.calls = []
        self.statement_type, self.estimated_bytes, self.rows = statement_type, estimated_bytes, rows

    def query(self, sql, job_config=None):
        self.calls.append((sql, job_config))
        return FakeJob(self.statement_type, self.estimated_bytes, self.rows)


ROWS = [("France", 10), ("Spain", 7), ("Italy", 5)]


def test_the_2025_loop_fails_on_a_real_row_iterator():
    results = real_row_iterator(ROWS)
    with pytest.raises(TypeError):
        for row, index in results[0:20]:   # verbatim from the 2025 lab
            pass


def test_dry_run_then_capped_run():
    client = FakeClient(rows=ROWS)
    backend = BigQueryBackend(client, max_bytes_billed=10**9, max_rows=2, labels={"agent": "t"})
    result = backend.run("SELECT store_country, amount FROM alice.t LIMIT 2")

    (sql1, dry), (sql2, real) = client.calls
    assert dry.dry_run is True and dry.use_query_cache is False
    assert real.dry_run in (None, False)
    assert real.maximum_bytes_billed == 10**9           # BigQuery enforces the cap itself
    assert real.labels == {"agent": "t"}
    assert result.columns == ["store_country", "amount"]
    assert result.rows == [{"store_country": "France", "amount": 10}, {"store_country": "Spain", "amount": 7}]
    assert result.truncated is True


def test_non_select_is_refused_by_the_dry_run():
    client = FakeClient(statement_type="DELETE")
    with pytest.raises(GuardError, match="DELETE"):
        BigQueryBackend(client).run("DELETE FROM alice.t WHERE true")
    assert len(client.calls) == 1                         # only the dry run was sent


def test_too_expensive_query_never_runs():
    client = FakeClient(estimated_bytes=5 * 10**9)
    with pytest.raises(GuardError, match="above the cap"):
        BigQueryBackend(client, max_bytes_billed=10**9).run("SELECT * FROM alice.huge")
    assert len(client.calls) == 1


def test_schema_description_uses_information_schema():
    class SchemaClient(FakeClient):
        def query(self, sql, job_config=None):
            self.calls.append((sql, job_config))
            class J:
                def result(self_inner):
                    return [{"table_name": "stg_sales", "column_name": "price", "data_type": "INT64"}]
            return J()
    client = SchemaClient()
    assert BigQueryBackend(client).describe_schema("alice") == [("stg_sales", "price", "INT64")]
    assert "`alice`.INFORMATION_SCHEMA.COLUMNS" in client.calls[0][0]
