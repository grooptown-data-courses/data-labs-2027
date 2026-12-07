"""Pre-flight check for the MongoDB lab (ISEP S9). Python 3.9+, standard library only.

Run it from the lab folder (the one with docker-compose.yml), BEFORE the session and again after
`docker compose up -d`:
    python3 tools/check_env.py
Also checks Docker's memory, other running containers and any lab container killed for lack of
memory (OOMKilled / exit 137). Every line says OK, WARN or FAIL with what to do. Exit code 1 if something FAILs.
Options: --port 27017 (host port of MongoDB, same as MONGO_PORT), --project mongolab (Compose project name).
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
MONGO_VERSION = "9.0.8"
STATUS_FILES = 572           # poll files in velib-lab-data.zip (2 of them are deliberately unreadable)
STATUS_DOCS = {114000, 111600}   # before / after the de-duplication of Part 3.4
failures = 0


def report(level, msg, fix=""):
    global failures
    failures += level == "FAIL"
    print(f"[{level:4}] {msg}" + (f"\n        -> {fix}" if fix else ""))


def run(cmd, timeout=60):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=LAB)
        return p.returncode, p.stdout.strip(), p.stderr.strip()
    except (FileNotFoundError, subprocess.TimeoutExpired) as e:
        return 127, "", str(e)


def version_tuple(v):
    return tuple(int(x) for x in v.lstrip("v").split("-")[0].split(".")[:3] if x.isdigit())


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


def emit(level, what, hint):
    report(level, what, hint)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=int(os.environ.get("MONGO_PORT", 27017)))
    ap.add_argument("--project", default="mongolab")
    ap.add_argument("--mode", choices=["docker", "native"], default="docker", help=argparse.SUPPRESS)
    a = ap.parse_args()

    # 1. Python
    if sys.version_info >= (3, 9):
        report("OK", f"Python {sys.version.split()[0]}")
    else:
        report("FAIL", f"Python {sys.version.split()[0]} is too old for this script", "install Python 3.9 or newer")

    # 2. Data
    status_dir = LAB / "data" / "raw" / "stationfeed" / "station_status"
    n = len(list(status_dir.rglob("*.json"))) if status_dir.is_dir() else 0
    info = list((LAB / "data" / "raw" / "stationfeed" / "station_information").rglob("*.json"))
    if n == STATUS_FILES and info:
        report("OK", f"dataset found: {n} poll files + station_information")
    else:
        report("FAIL", f"dataset not found or incomplete in {LAB / 'data'} ({n} poll files, expected {STATUS_FILES})",
               "unzip velib-lab-data.zip so that data/raw/stationfeed/... exists next to docker-compose.yml")

    running = False
    killed = False
    if a.mode == "docker":
        # 3. Docker engine and Compose v2
        code, out, err = run(["docker", "info", "--format", "{{.ServerVersion}}"])
        if code != 0:
            report("FAIL", "Docker engine not reachable", "install / start Docker Desktop (or Docker Engine on Linux)")
            return finish()
        report("OK", f"Docker engine {out}")
        code, out, err = run(["docker", "compose", "version", "--short"])
        if code != 0:
            report("FAIL", "`docker compose` (v2) not found", "update Docker; the old `docker-compose` v1 is not supported")
        elif version_tuple(out) < (2, 20):
            report("WARN", f"Docker Compose {out} is old", "update Docker Compose to 2.20 or newer")
        else:
            report("OK", f"Docker Compose {out}")
        free = shutil.disk_usage(str(LAB)).free / 1e9
        report("OK" if free > 3 else "WARN", f"free disk on this laptop: {free:.1f} GB",
               "" if free > 3 else "the MongoDB image (~1 GB) and data need ~3 GB")
        code, out, _ = run(["docker", "compose", "-p", a.project, "ps", "-q", "mongo1"])
        running = code == 0 and bool(out)
        # memory: Docker's total, other running containers, a mongod killed by an out-of-memory (exit 137)
        killed = check_docker_memory(["docker", "compose", "-p", a.project], LAB, emit, min_gb=2,
                            need="MongoDB (one node, three with --profile rs) needs about 1 GB")
    else:
        running = True

    # 4. Port (only meaningful before the lab is started)
    if not running:
        with socket.socket() as s:
            s.settimeout(1)
            busy = s.connect_ex(("127.0.0.1", a.port)) == 0
        if busy:
            report("WARN", f"port {a.port} is already used on this laptop (another MongoDB?)",
                   f"stop it, or start the lab with another port: MONGO_PORT=27018 docker compose up -d")
        else:
            report("OK", f"port {a.port} is free")
        if not killed:  # a killed mongod already has its own FAIL/WARN line: the lab was started
            report("WARN", "the lab is not started yet", "run `docker compose up -d`, then run this check again")
        return finish()

    # 5. The running database
    js = ("const h = db.hello(); const v = db.getSiblingDB('velib');"
          "print(JSON.stringify({version: db.version(), set: h.setName || null, primary: !!h.isWritablePrimary,"
          "stations: v.stations.countDocuments(), status: v.status.estimatedDocumentCount()}))")
    if a.mode == "docker":
        cmd = ["docker", "compose", "-p", a.project, "exec", "-T", "mongo1", "mongosh", "--quiet", "--eval", js]
    else:
        cmd = [os.environ.get("MONGOSH", "mongosh"), "--quiet", f"mongodb://127.0.0.1:{a.port}/", "--eval", js]
    code, out, err = run(cmd)
    try:
        r = json.loads(out.splitlines()[-1])
    except (ValueError, IndexError):
        report("FAIL", "cannot query MongoDB", f"see `docker compose logs mongo1` ({err[:120]})")
        return finish()
    report("OK" if r["version"] == MONGO_VERSION else "WARN", f"MongoDB server {r['version']} (lab pinned to {MONGO_VERSION})")
    if r["set"] == "rs0" and r["primary"]:
        report("OK", "replica set rs0 is initiated and this node is PRIMARY")
    else:
        report("FAIL", f"replica set not ready (set={r['set']}, primary={r['primary']})",
               "wait 20 s and retry; if it persists: docker compose down -v && docker compose up -d")
    if r["stations"] == 198 and r["status"] in STATUS_DOCS:
        report("OK", f"velib database loaded: {r['stations']} stations, {r['status']} status documents")
    else:
        report("FAIL", f"velib database not (fully) loaded: {r['stations']} stations, {r['status']} status documents",
               "check `docker compose logs loader`; reload with: RELOAD=1 docker compose up loader")
    return finish()


def finish():
    print("\nAll good: you are ready for the lab." if failures == 0 else f"\n{failures} problem(s) to fix (see -> lines).")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
