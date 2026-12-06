import json
from datetime import date
from types import SimpleNamespace

import pytest

from agentlab.ingestion import GcsWriter, IngestionTool, LocalWriter, SaleContract, validate_sale

C = SaleContract(frozenset({"France", "Spain"}))
TODAY = date(2026, 11, 24)
GOOD = dict(customer_id=7, product_count=2, price=80, sale_date="2026-01-05",
            in_store=True, store_country="Spain")


def errors(**changes):
    return validate_sale(**{**GOOD, **changes}, contract=C, today=TODAY)


def test_valid_rows():
    assert errors() == []
    assert errors(in_store=False, store_country="Not specified") == []


@pytest.mark.parametrize("changes", [
    dict(customer_id=0), dict(customer_id="7"), dict(product_count=0), dict(product_count=True),
    dict(price=-5), dict(price=99.5), dict(price=10**6), dict(in_store="yes"),
    dict(sale_date="05/01/2026"), dict(sale_date="2030-01-01"), dict(sale_date="1999-12-31"),
    dict(store_country="france"), dict(store_country="Atlantis"),
    dict(store_country="Not specified"),          # in store but no country
])
def test_invalid_rows(changes):
    assert errors(**changes)


def test_local_writer_never_overwrites(tmp_path):
    w = LocalWriter(tmp_path)
    w.write("a.csv", "x", {})
    with pytest.raises(FileExistsError):
        w.write("a.csv", "y", {})
    assert (tmp_path / "sales" / "a.csv").read_text() == "x"


def test_gcs_writer_sets_metadata_and_no_overwrite_precondition():
    calls = {}

    class Blob:
        def __init__(self, name):
            self.name, self.metadata = name, None

        def upload_from_string(self, content, **kw):
            calls.update(content=content, metadata=self.metadata, **kw)

    class Bucket:
        def blob(self, name):
            calls["blob"] = name
            return Blob(name)

    client = SimpleNamespace(bucket=lambda name: calls.setdefault("bucket", name) and Bucket())
    uri = GcsWriter(client, "my-bucket", "raw/sales/").write("s.csv", "H\n1\n", {"approval": "x"})
    assert uri == "gs://my-bucket/raw/sales/s.csv"
    assert calls["if_generation_match"] == 0 and calls["metadata"] == {"approval": "x"}
    assert calls["content_type"] == "text/csv"


def test_insert_sale_writes_csv_and_audit(tmp_path):
    audit = tmp_path / "audit.jsonl"
    tool = IngestionTool(LocalWriter(tmp_path / "landing"), C, audit_log=audit)
    ctx = SimpleNamespace(user_id="student-1", tool_confirmation=SimpleNamespace(confirmed=True))
    out = tool.insert_sale(**GOOD, tool_context=ctx)
    assert out["status"] == "success"
    lines = open(out["written_to"]).read().splitlines()
    assert lines == ["USER_ID,PRODUCT_COUNT,PRICE,DATE,IN_STORE,STORE_COUNTRY",
                     "7,2,80,2026-01-05,true,Spain"]
    record = json.loads(audit.read_text())
    assert record["requested_by"] == "student-1" and record["row"][0] == 7


def test_invalid_row_writes_nothing_and_asks_nobody(tmp_path):
    tool = IngestionTool(LocalWriter(tmp_path), C, audit_log=tmp_path / "a.jsonl")
    bad = {**GOOD, "store_country": "Atlantis"}
    assert tool.needs_human_approval(**bad) is False
    assert tool.insert_sale(**bad)["status"] == "refused"
    assert tool.written == [] and not (tmp_path / "a.jsonl").exists()
    assert tool.needs_human_approval(**GOOD) is True
