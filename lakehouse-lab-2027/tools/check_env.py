"""Check that the lakehouse lab environment works, before the session (teacher) or at its start (students).

Run on the HOST, from the lab folder, after `docker compose up -d --build`:
    python3 tools/check_env.py            (Python 3.9 or newer, standard library only)
    python3 tools/check_env.py --project lh-w39-lake    (if the stack runs under another compose project name)
It checks: Docker + Compose, the 3 services, the host ports, then INSIDE the lab container the versions,
the S3 API, the Iceberg REST catalog, DuckDB and a 1-row Spark write/read on Iceberg.
"""
import json
import os
import subprocess
import sys
import urllib.request

# Runs on the laptop with the standard library only: Python 3.9 or newer (the stock macOS python3 is 3.9).
if sys.version_info < (3, 9):
    sys.exit(f"Python {sys.version_info.major}.{sys.version_info.minor} is too old for this check: Python 3.9 or newer "
             "is needed on the laptop (macOS: the stock /usr/bin/python3 is fine; Windows: the python3 of the Ubuntu "
             "WSL 2 terminal; Linux: the system python3). The lab scripts themselves run inside the container.")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT = sys.argv[sys.argv.index("--project") + 1] if "--project" in sys.argv else None
S3_PORT = os.environ.get("LH_S3_PORT", "18933")
CATALOG_PORT = os.environ.get("LH_CATALOG_PORT", "18981")
FILER_PORT = os.environ.get("LH_FILER_PORT", "18988")
ok = True


def report(passed, what, detail=""):
    global ok
    ok &= passed
    print(f"[{'OK' if passed else 'FAIL'}] {what}" + (f"  ({detail})" if detail else ""))


def run(cmd, timeout=300):
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip()


compose = ["docker", "compose"] + (["-p", PROJECT] if PROJECT else [])

rc, out = run(["docker", "version", "--format", "{{.Server.Version}}"])
report(rc == 0, "Docker engine running", out.splitlines()[-1] if out else "")
rc, out = run(["docker", "compose", "version", "--short"])
report(rc == 0, "Docker Compose v2", out)

rc, out = run(compose + ["ps", "--format", "json"])
states = {}
for line in out.splitlines():
    try:
        d = json.loads(line)
    except json.JSONDecodeError:
        continue
    for item in d if isinstance(d, list) else [d]:
        states[item.get("Service")] = item.get("State")
if ok and not states:
    # Docker runs but no container of the lab exists: the normal state BEFORE the setup, not 8 failures.
    print("\nThe lab is not started yet: this is normal before the setup. Follow the Setup section of "
          "student/LAB.md (`docker compose up -d --build`), then run check_env.py again.")
    sys.exit(1)
for svc in ("s3", "catalog", "lab"):
    report(states.get(svc) == "running", f"service {svc} running", states.get(svc, "not found: run `docker compose up -d --build`"))


def http(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception as e:  # noqa: BLE001
        return str(e)


report(http(f"http://127.0.0.1:{CATALOG_PORT}/v1/config") == 200, f"Iceberg REST catalog on localhost:{CATALOG_PORT}")
s3_status = http(f"http://127.0.0.1:{S3_PORT}/")
report(isinstance(s3_status, int), f"S3 API on localhost:{S3_PORT}", f"HTTP {s3_status} (403 is fine: no credentials)")
report(http(f"http://127.0.0.1:{FILER_PORT}/") == 200, f"SeaweedFS file browser on localhost:{FILER_PORT}")

INSIDE = r"""
import sys, importlib.metadata as md, subprocess
print("python", sys.version.split()[0])
for p in ("pyspark", "pyiceberg", "pyiceberg-core", "duckdb", "pyarrow", "pandas"):
    print(p, md.version(p))
print(subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0])
from common import s3, catalog, duck, spark
fs = s3(); fs.create_dir("lake"); print("S3 OK, bucket lake")
cat = catalog(); cat.create_namespace_if_not_exists("envcheck"); print("catalog OK, namespaces:", cat.list_namespaces())
print("duckdb OK", duck().execute("SELECT 42").fetchone()[0])
s = spark()
s.sql("CREATE TABLE IF NOT EXISTS envcheck.ping (x INT) USING iceberg")
s.sql("INSERT INTO envcheck.ping VALUES (1)")
print("spark+iceberg OK, rows:", s.sql("SELECT count(*) FROM envcheck.ping").first()[0])
s.sql("DROP TABLE envcheck.ping PURGE"); cat.drop_namespace("envcheck")
print("ALL-INSIDE-OK")
"""
rc, out = run(compose + ["exec", "-T", "lab", "python", "-c", INSIDE], timeout=600)
lines = [l for l in out.splitlines() if not any(w in l for w in ("WARN", "log4j", "setLogLevel"))]
print("\n".join("     " + l for l in lines[-16:]))
report(rc == 0 and "ALL-INSIDE-OK" in out, "inside the lab container: versions, S3, catalog, DuckDB, Spark + Iceberg")

print("\nREADY" if ok else "\nNOT READY: read the FAIL lines above (README.md, section Troubleshooting)")
sys.exit(0 if ok else 1)
