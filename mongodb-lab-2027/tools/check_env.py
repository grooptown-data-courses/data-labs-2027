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


def offer_to_stop_others(mine, emit, need_gb=0):
    """Other running Docker containers (not of this lab): list them with their memory and offer to stop them.

    mine: IDs, names or compose project names of THIS lab's containers (never stopped); need_gb: memory the lab needs
    (0 = not shown); emit(level, what, hint): level = "OK" / "WARN" / "FAIL". Returns the names it stopped.
    Asks "Stop these N other containers ...? [y/N]" (default No) only in a terminal. --yes or LAB_STOP_OTHERS=1 stops
    without asking; LAB_STOP_OTHERS=0, CI or no terminal (teacher scripts, pipes): a WARN line only, never a stop.
    Only `docker stop` (never rm, never a volume); prints the `docker start ...` line that brings them back.
    Same copy in every lab check that uses Docker.
    """
    import os
    import re
    import subprocess
    import sys

    def sh(cmd, timeout=60):
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            return p.returncode, p.stdout.strip()
        except (OSError, subprocess.SubprocessError) as e:
            return 1, str(e)

    def gb(size):  # "512.3MiB" / "1.2GB" -> GB (GiB)
        m = re.match(r"\s*([\d.]+)\s*([kKMGT]?i?B)", size or "")
        exp = {"b": 0, "k": 1, "m": 2, "g": 3, "t": 4}
        return float(m.group(1)) * 1024 ** exp[m.group(2)[0].lower()] / 1024 ** 3 if m else 0.0

    def used():  # {container name: GB} of every running container
        rc, out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"], timeout=90)
        return {ln.split("\t")[0]: gb(ln.split("\t")[1].split("/")[0]) for ln in out.splitlines() if "\t" in ln} if rc == 0 else {}

    def size(x):
        return f"{x:.1f} GB" if x >= 1 else f"{x * 1024:.0f} MB"

    keep = {str(x) for x in mine if x}
    rc, out = sh(["docker", "ps", "--no-trunc", "--format", '{{.ID}}\t{{.Names}}\t{{.Label "com.docker.compose.project"}}'])
    if rc != 0:
        return []
    others = []
    for ln in out.splitlines():
        cid, name, project = (ln.split("\t") + ["", "", ""])[:3]
        if not keep.intersection({cid, cid[:12], name, project}):
            others.append((name, project))
    rc, out = sh(["docker", "info", "--format", "{{.MemTotal}}"])
    total = int(out) / 1024 ** 3 if rc == 0 and out.isdigit() else 0.0
    if not others:
        emit("OK", "no other Docker container running", "")
        return []
    mem = used()
    names = [n for n, _ in others]
    theirs = sum(mem.get(n, 0.0) for n in names)
    free = total - sum(mem.values()) if total else 0.0
    what = f"{len(names)} other running container(s), not of this lab: they use {size(theirs)}"
    if total:
        what += f" of Docker's {total:.1f} GB ({free:.1f} GB free" + (f", this lab needs about {need_gb:g} GB)" if need_gb else ")")
    stop, start = "docker stop " + " ".join(names), "docker start " + " ".join(names)
    flag = os.environ.get("LAB_STOP_OTHERS", "").strip().lower()
    if "--yes" in sys.argv[1:] or flag in ("1", "y", "yes", "true"):
        go = True
    elif flag in ("0", "n", "no", "false") or os.environ.get("CI") or not (sys.stdin.isatty() and sys.stdout.isatty()):
        go = None
    else:
        go = False
    emit("WARN", what, f"to free memory: {stop}   (to get them back later: {start})" if go is None else "")
    for n, project in others:
        print(f"      - {n}" + (f" (stack {project})" if project else "") + (f": {size(mem[n])}" if n in mem else ""))
    if go is None:
        return []
    if go is False:
        try:
            go = input(f"  ? Stop these {len(names)} other containers to free memory for this lab? [y/N] ").strip().lower() in ("y", "yes")
        except (EOFError, KeyboardInterrupt):
            print()
            go = False
    if not go:
        print(f"      left running. If this lab is slow or killed: {stop}")
        return []
    rc, out = sh(["docker", "stop"] + names, timeout=300)
    stopped = [n for n in names if n in out.split()] if rc != 0 else names
    after = used()
    left = total - sum(after.values()) if total else 0.0
    emit("OK" if stopped else "WARN", f"stopped {len(stopped)} other container(s) (nothing deleted)"
         + (f": {left:.1f} GB of Docker memory free now" if total else ""), "" if stopped else f"docker stop failed: {out[:120]}")
    if stopped:
        print(f"      to start them again after the lab: docker start {' '.join(stopped)}")
    return stopped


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
    offer_to_stop_others(mine, emit, min_gb or 0)  # other stacks: list + "Stop these N other containers? [y/N]"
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
    ap.add_argument("--yes", action="store_true", help="stop the other running Docker containers without asking")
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
               "python3 -m zipfile -e velib-lab-data.zip data   (so that data/raw/stationfeed/... exists next to docker-compose.yml)")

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
