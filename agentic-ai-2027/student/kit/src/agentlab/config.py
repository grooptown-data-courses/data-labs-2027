"""Read the environment (.env) once and build backends, policies and tools.

DATA_BACKEND=duckdb   -> everything offline (default, no GCP, no key)
DATA_BACKEND=bigquery -> real BigQuery / Cloud Storage (needs GCP access)
"""
from __future__ import annotations

import os
from pathlib import Path

from .guard import GuardPolicy
from .ingestion import GcsWriter, IngestionTool, LocalWriter, SaleContract

KIT_ROOT = Path(os.environ.get("KIT_ROOT", Path(__file__).resolve().parents[2]))
OFFLINE_DATASET = "shop"


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def backend_name() -> str:
    return os.environ.get("DATA_BACKEND", "duckdb").lower()


def allowed_datasets() -> set[str]:
    if backend_name() == "duckdb":
        return {OFFLINE_DATASET}
    raw = os.environ.get("ALLOWED_DATASETS") or os.environ["BQ_DATASET"]
    return {d.strip() for d in raw.split(",") if d.strip()}


def policy() -> GuardPolicy:
    project = os.environ.get("GOOGLE_CLOUD_PROJECT", "")
    return GuardPolicy(
        allowed_datasets=allowed_datasets(),
        dialect="duckdb" if backend_name() == "duckdb" else "bigquery",
        max_rows=_int("MAX_ROWS", 100),
        allowed_projects={project} if project else set())


def duckdb_path() -> str:
    return os.environ.get("DUCKDB_PATH", str(KIT_ROOT / "data" / "lab.duckdb"))


def make_backend(agent_name: str = "text_to_sql"):
    from .backends import BigQueryBackend, DuckDBBackend
    if backend_name() == "duckdb":
        return DuckDBBackend(duckdb_path(), max_rows=_int("MAX_ROWS", 100))
    from google.cloud import bigquery
    from .identity import BQ_SCOPES, agent_credentials
    client = bigquery.Client(
        project=os.environ["GOOGLE_CLOUD_PROJECT"],
        credentials=agent_credentials("BQ_AGENT_SERVICE_ACCOUNT", BQ_SCOPES),
        location=os.environ.get("BQ_LOCATION", "EU"))
    return BigQueryBackend(client, max_bytes_billed=_int("MAX_BYTES_BILLED", 1_000_000_000),
                           max_rows=_int("MAX_ROWS", 100), labels={"agent": agent_name})


def reference_countries() -> frozenset[str]:
    path = KIT_ROOT / "data" / "reference" / "countries.txt"
    return frozenset(line.strip() for line in path.read_text(encoding="utf-8").splitlines()
                     if line.strip() and not line.startswith("#"))


def make_ingestion_tool() -> IngestionTool:
    contract = SaleContract(allowed_countries=reference_countries())
    audit = Path(os.environ.get("AUDIT_LOG", KIT_ROOT / "audit.jsonl"))
    if backend_name() == "duckdb":
        writer = LocalWriter(root=Path(os.environ.get("OFFLINE_LANDING", KIT_ROOT / "data" / "landing")),
                             prefix="sales")
    else:
        from google.cloud import storage
        from .identity import GCS_SCOPES, agent_credentials
        client = storage.Client(project=os.environ["GOOGLE_CLOUD_PROJECT"],
                                credentials=agent_credentials("INGESTION_AGENT_SERVICE_ACCOUNT", GCS_SCOPES))
        writer = GcsWriter(client=client, bucket=os.environ["GCS_BUCKET"], prefix=os.environ["GCS_PREFIX"])
    return IngestionTool(writer=writer, contract=contract, audit_log=audit)
