"""Part II, agent 2: the ingestion tool, made safe.

The 2025 version wrote whatever the model sent straight into the raw zone, with
the shared service-account key, and nobody approved anything. Now:

  1. VALIDATE against a data contract (types, ranges, reference lists);
     invalid rows are refused before anyone is asked;
  2. APPROVE: a human confirms every write (ADK tool confirmation, see
     multi_agent/ingestion_agent/agent.py);
  3. WRITE with the agent's OWN identity (a dedicated service account that can
     only create objects under one prefix), never overwrite (if_generation_match=0);
  4. AUDIT: who asked, what was written, where (JSONL log + object metadata).
"""
from __future__ import annotations

import csv
import io
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

CSV_COLUMNS = ["USER_ID", "PRODUCT_COUNT", "PRICE", "DATE", "IN_STORE", "STORE_COUNTRY"]
NOT_SPECIFIED = "Not specified"


@dataclass(frozen=True)
class SaleContract:
    """The data contract of one sales line (agreed with the data owner)."""
    allowed_countries: frozenset[str]
    max_product_count: int = 100
    max_price: int = 100_000          # whole euros, total of the line (our synthetic data)
    min_date: date = date(2015, 1, 1)


def validate_sale(customer_id: Any, product_count: Any, price: Any, sale_date: Any,
                  in_store: Any, store_country: Any, contract: SaleContract,
                  today: date | None = None) -> list[str]:
    """Return the list of contract violations (empty list = valid)."""
    today = today or date.today()
    errors: list[str] = []
    if not isinstance(customer_id, int) or isinstance(customer_id, bool) or customer_id <= 0:
        errors.append("customer_id must be a positive integer")
    if not isinstance(product_count, int) or isinstance(product_count, bool) \
            or not 1 <= product_count <= contract.max_product_count:
        errors.append(f"product_count must be an integer between 1 and {contract.max_product_count}")
    if not isinstance(price, int) or isinstance(price, bool) or not 1 <= price <= contract.max_price:
        errors.append(f"price must be an integer between 1 and {contract.max_price} (euros, line total)")
    if not isinstance(in_store, bool):
        errors.append("in_store must be true or false")
    # TODO (contract-rules): sale_date: ISO YYYY-MM-DD between contract.min_date and today. store_country: in contract.allowed_countries, or NOT_SPECIFIED only when in_store is False. Append one message per violation to errors. Run: pytest tests/test_ingestion.py
    return errors


def sale_csv(customer_id: int, product_count: int, price: int, sale_date: str,
             in_store: bool, store_country: str) -> str:
    """One-line CSV with the same header as the raw sales files of the dbt TP."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(CSV_COLUMNS)
    writer.writerow([customer_id, product_count, price, sale_date,
                     "true" if in_store else "false", store_country])
    return buf.getvalue()


# --------------------------------------------------------------------------- writers
@dataclass
class LocalWriter:
    """Offline landing zone: a folder that mirrors gs://<bucket>/<prefix>/."""
    root: Path
    prefix: str = "sales"

    def write(self, name: str, content: str, metadata: dict[str, str]) -> str:
        folder = Path(self.root) / self.prefix
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / name
        with open(path, "x", encoding="utf-8") as f:   # "x": never overwrite
            f.write(content)
        return str(path)


@dataclass
class GcsWriter:
    """Real landing zone on Cloud Storage (google-cloud-storage 3.x). Needs GCP."""
    client: Any            # google.cloud.storage.Client built with the agent's identity
    bucket: str
    prefix: str

    def write(self, name: str, content: str, metadata: dict[str, str]) -> str:
        blob = self.client.bucket(self.bucket).blob(f"{self.prefix.rstrip('/')}/{name}")
        blob.metadata = metadata
        # if_generation_match=0: fails if the object already exists (no overwrite)
        blob.upload_from_string(content, content_type="text/csv", if_generation_match=0)
        return f"gs://{self.bucket}/{blob.name}"


# --------------------------------------------------------------------------- the tool
@dataclass
class IngestionTool:
    writer: Any
    contract: SaleContract
    agent_name: str = "ingestion_agent"
    audit_log: Path | None = None
    written: list[str] = field(default_factory=list)

    def needs_human_approval(self, customer_id: int, product_count: int, price: int,
                             sale_date: str, in_store: bool, store_country: str,
                             tool_context=None) -> bool:
        """Used as ADK `require_confirmation`: ask a human only for VALID rows.
        Invalid rows are refused by insert_sale without bothering anyone."""
        return not validate_sale(customer_id, product_count, price, sale_date,
                                 in_store, store_country, self.contract)

    def insert_sale(self, customer_id: int, product_count: int, price: int, sale_date: str,
                    in_store: bool, store_country: str, tool_context=None) -> dict[str, Any]:
        """Add ONE sales line to the raw sales landing zone (after human approval).

        Args:
            customer_id: id of the customer who bought (positive integer).
            product_count: number of products in the line (1 to 100).
            price: total price of the line in whole euros (integer).
            sale_date: date of the sale, YYYY-MM-DD, not in the future.
            in_store: true if bought in a store, false if online.
            store_country: country of the store, exact name from the reference
                list, or 'Not specified' for an online sale.
        """
        errors = validate_sale(customer_id, product_count, price, sale_date,
                               in_store, store_country, self.contract)
        if errors:
            return {"status": "refused", "errors": errors,
                    "hint": "Ask the user to correct these fields. Nothing was written."}
        requested_by = getattr(tool_context, "user_id", None) or "unknown"
        now = datetime.now(timezone.utc)
        name = f"sale_{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:8]}.csv"
        confirmation = getattr(tool_context, "tool_confirmation", None)
        approval = "human-confirmed" if confirmation is not None and confirmation.confirmed \
            else "no-confirmation-recorded"
        metadata = {"written_by_agent": self.agent_name, "requested_by": requested_by,
                    "approval": approval}
        location = self.writer.write(name, sale_csv(customer_id, product_count, price,
                                                    sale_date, in_store, store_country), metadata)
        self.written.append(location)
        self._audit({"at": now.isoformat(), "agent": self.agent_name, "requested_by": requested_by,
                     "location": location, "row": [customer_id, product_count, price, sale_date,
                                                   in_store, store_country]})
        return {"status": "success", "written_to": location,
                "note": "Visible in stg_sales after the next pipeline run (offline) "
                        "or immediately through the external table (BigQuery)."}

    def _audit(self, record: dict[str, Any]) -> None:
        path = self.audit_log or Path(os.environ.get("AUDIT_LOG", "audit.jsonl"))
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
