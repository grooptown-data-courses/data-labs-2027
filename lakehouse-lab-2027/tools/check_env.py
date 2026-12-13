"""Check that the lakehouse lab environment works, before the session (teacher) or at its start (students).

Run on the HOST, from the lab folder, after `docker compose up -d --build`:
    python3 tools/check_env.py            (Python 3.9 or newer, standard library only)
    python3 tools/check_env.py --project lh-w39-lake    (if the stack runs under another compose project name)
It checks: Docker + Compose, the 3 services, the host ports, then INSIDE the lab container the versions,
the S3 API, the Iceberg REST catalog, DuckDB and a 1-row Spark write/read on Iceberg. It also WARNs when Docker has
less than 4 GB or other containers run, and FAILs when a container of the lab was killed for lack of memory (OOM, exit 137).
Last line: READY, or NOT READY (exit code 1).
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
    try:
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()
    except FileNotFoundError:
        return 127, f"{cmd[0]}: not found (install Docker Desktop, or Docker Engine + Compose v2 on Linux)"
    except subprocess.TimeoutExpired:
        return 124, f"no answer after {timeout} s: {' '.join(cmd[:4])} ..."


def emit(level, what, hint=""):
    if level == "WARN":
        print(f"[WARN] {what}" + (f"  ({hint})" if hint else ""))
    else:
        report(level == "OK", what, hint)


def check_docker_memory(compose, cwd, emit, min_gb=None, need=""):
    """Docker memory, other running containers, and containers of THIS lab killed for lack of memory.

    Returns True when a container of this lab was found killed (OOMKilled or exit 137).

    compose: the `docker compose ...` command of the lab (with -p if any); cwd: the folder of its compose file;
    emit(level, what, hint): level = "OK" / "WARN" / "FAIL". Same check in the Airflow, ELK, lakehouse,
    Neo4j, Kafka and MongoDB labs: an out-of-memory kill shows up as exit code 137 / OOMKilled=true, often with no clear error in the logs.
    """
    def sh(cmd):
        try:
            p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=30)
            return p.returncode, p.stdout.strip()
        except (OSError, subprocess.SubprocessError) as e:
            return 1, str(e)

    fix_mem = "Docker Desktop > Settings > Resources > Memory (Windows: .wslconfig)"
    if min_gb:
        rc, out = sh(["docker", "info", "--format", "{{.MemTotal}}"])
        if rc == 0 and out.isdigit():
            gb = int(out) / 1024 ** 3
            emit("OK" if gb >= min_gb else "WARN", f"Docker memory {gb:.1f} GB",
                 "" if gb >= min_gb else f"{need}: give Docker >= {min_gb:g} GB ({fix_mem}) and stop other stacks")
    rc, out = sh(list(compose) + ["ps", "-a", "-q"])
    mine = set(out.split()) if rc == 0 else set()
    rc, out = sh(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"])
    others = [ln.split(" ", 1)[1] for ln in out.splitlines() if " " in ln and ln.split(" ", 1)[0] not in mine] if rc == 0 else []
    if others:
        emit("WARN", f"{len(others)} other running container(s): " + ", ".join(others[:5]) + (" ..." if len(others) > 5 else ""),
             "they share Docker's memory: stop them (docker compose down in their folder) if this lab is slow or killed")
    if not mine:
        return False
    rc, out = sh(["docker", "inspect", "--format",
                  "{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}} {{.RestartCount}}"] + sorted(mine))
    killed = False
    for ln in out.splitlines() if rc == 0 else []:
        name, status, code, oom, restarts = (ln.split() + ["", "", "", "", "0"])[:5]
        name = name.lstrip("/")
        if oom == "true":
            killed = True
            emit("FAIL", f"container {name} was killed: out of memory (exit {code}, OOMKilled)",
                 f"stop your other Docker stacks, give Docker more memory ({fix_mem}), then docker compose up -d")
        elif status != "running" and code == "137":
            killed = True
            emit("WARN", f"container {name} was killed (exit 137)",
                 "out of memory, or stopped by force: stop your other Docker stacks, then docker compose up -d")
        elif restarts.isdigit() and int(restarts) > 0:
            emit("WARN", f"container {name} restarted {restarts} time(s)", "docker compose logs: often out of memory")
    if not killed:
        emit("OK", f"no container of this lab killed for lack of memory ({len(mine)} checked)", "")
    return killed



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
killed = False
if rc == 0:
    # peak measured 2026-11-27: lab 1.26 GiB + S3 0.75 GiB + catalog 0.25 GiB; same 3.7 GiB floor as
    # tools/check_setup.py (a "4 GB" Docker Desktop setting shows about 3.8 GiB), the hint asks for 5 GB (margin);
    # run before the "not started" test: `compose ps` lists running containers only, a killed lab must not look new
    killed = check_docker_memory(compose, ROOT, emit, min_gb=3.7,
                                 need="the lab stack peaks at about 2.3 GB, set 5 GB to keep a margin")
if ok and not states and killed:  # only the killed line(s) above are WARN: the lab was started, not new
    report(False, "no service of the lab is running: a container was killed (see above)",
           "stop your other Docker stacks, then `docker compose up -d --build` and run check_env.py again")
if ok and not states:
    # Docker runs but no container of the lab exists: the normal state BEFORE the setup, not 8 failures.
    print("\nThe lab is not started yet: this is normal before the setup. Follow the Setup section of "
          "student/LAB.md (`docker compose up -d --build`), then run check_env.py again.")
    sys.exit(1)
for svc in ("s3", "catalog", "lab"):
    report(states.get(svc) == "running", f"service {svc} running", states.get(svc, (
        "not running: killed, see above; " if killed else "not found: ") + "run `docker compose up -d --build`"))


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
