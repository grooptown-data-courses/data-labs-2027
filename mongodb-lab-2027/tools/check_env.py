"""Pre-flight check for the MongoDB lab (ISEP S9). Python 3.9+, standard library only.

Run it from the lab folder (the one with docker-compose.yml), BEFORE the session and again after
`docker compose up -d`:
    python3 tools/check_env.py
Every line says OK, WARN or FAIL with what to do. Exit code 1 if something FAILs.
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
