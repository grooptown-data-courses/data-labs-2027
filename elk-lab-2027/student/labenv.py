"""Connection settings for the ELK lab scripts (local Docker Compose or Elastic Cloud).

Order of precedence:
1. Environment variables (Elastic Cloud or any other cluster):
     ES_URL       e.g. https://my-deployment.es.europe-west1.gcp.elastic.cloud:443
     KIBANA_URL   e.g. https://my-deployment.kb.europe-west1.gcp.elastic.cloud:443
     ES_API_KEY   (preferred on Cloud: an API key, base64 "encoded" value)  or  ES_USER + ES_PASSWORD
2. Otherwise the local Docker Compose file `../compose/.env` written by make_env.py
   (user `elastic`, ports ES_PORT / KIBANA_PORT, plain HTTP on 127.0.0.1).

Never print the password or the key. Never hard-code them in a script you commit.
"""
from __future__ import annotations

import base64
import os
import sys
from pathlib import Path

# The elasticsearch 9.x client needs Python >= 3.10: stop early with a clear message (SETUP.md step 1).
if sys.version_info < (3, 10):
    sys.exit(f"Python {sys.version_info.major}.{sys.version_info.minor} is too old for this lab: Python 3.10 or newer "
             "is needed (the elasticsearch 9.x client does not install on 3.9).\n"
             "Delete .venv and create it again with a newer python, e.g. python3.12 -m venv .venv "
             "(SETUP.md step 1), then pip install \"elasticsearch>=9.5,<10\".")

HERE = Path(__file__).resolve().parent
DEFAULT_ENV_FILE = HERE.parent / "compose" / ".env"


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            values[k.strip()] = v.strip().strip('"').strip("'")
    return values


def settings() -> dict[str, str | None]:
    """Return es_url, kibana_url and either api_key or user/password."""
    env_file = Path(os.environ.get("LAB_ENV_FILE", DEFAULT_ENV_FILE))
    file_vals = _read_env_file(env_file)
    es_url = os.environ.get("ES_URL") or f"http://127.0.0.1:{file_vals.get('ES_PORT', '9200')}"
    kibana_url = os.environ.get("KIBANA_URL") or f"http://127.0.0.1:{file_vals.get('KIBANA_PORT', '5601')}"
    api_key = os.environ.get("ES_API_KEY")
    user = os.environ.get("ES_USER", "elastic")
    password = os.environ.get("ES_PASSWORD") or file_vals.get("ELASTIC_PASSWORD")
    if not api_key and not password:
        raise SystemExit(
            "No credentials: run `python make_env.py` in compose/ (local) "
            "or export ES_URL + ES_API_KEY (Elastic Cloud). See SETUP.md."
        )
    return {
        "es_url": es_url.rstrip("/"),
        "kibana_url": kibana_url.rstrip("/"),
        "api_key": api_key,
        "user": None if api_key else user,
        "password": None if api_key else password,
    }


def auth_header(s: dict | None = None) -> dict[str, str]:
    s = s or settings()
    if s["api_key"]:
        return {"Authorization": f"ApiKey {s['api_key']}"}
    token = base64.b64encode(f"{s['user']}:{s['password']}".encode()).decode()
    return {"Authorization": f"Basic {token}"}


def es_client(**kwargs):
    """Official Python client (pip install 'elasticsearch>=9.5,<10')."""
    from elasticsearch import Elasticsearch

    s = settings()
    if s["api_key"]:
        return Elasticsearch(s["es_url"], api_key=s["api_key"], **kwargs)
    return Elasticsearch(s["es_url"], basic_auth=(s["user"], s["password"]), **kwargs)
