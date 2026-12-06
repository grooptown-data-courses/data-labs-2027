"""One identity per agent, no key files.

Each agent runs as its OWN service account, obtained by impersonation from
the caller's Application Default Credentials (ADC). Nobody downloads a JSON
key: the student (or the lab machine) only needs
`roles/iam.serviceAccountTokenCreator` on the agent's service account.

    bq_agent        -> sa-agent-bq-reader@<project>   BigQuery Data Viewer on ONE dataset
                                                     + BigQuery Job User on the project
    ingestion_agent -> sa-agent-ingest@<project>      Storage Object Creator on the bucket,
                                                     IAM condition on the prefix

The commands that create them are in infra/identities.sh (printed, not run).
If the variable is empty, ADC is used as is (fine for a personal sandbox, not
for a shared project).
"""
from __future__ import annotations

import os

BQ_SCOPES = ["https://www.googleapis.com/auth/bigquery"]
GCS_SCOPES = ["https://www.googleapis.com/auth/devstorage.read_write"]


def agent_credentials(service_account_env: str, scopes: list[str]):
    """Credentials of the agent's own service account (or plain ADC as fallback)."""
    import google.auth
    from google.auth import impersonated_credentials

    source, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    target = os.environ.get(service_account_env, "").strip()
    if not target:
        return source
    return impersonated_credentials.Credentials(
        source_credentials=source, target_principal=target,
        target_scopes=scopes, lifetime=3600)
