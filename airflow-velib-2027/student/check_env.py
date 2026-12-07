#!/usr/bin/env python3
"""Setup check of the Airflow Vélib' lab (Episode 0): run it before the session, at home.

    python3 check_env.py

Checks Python, Docker, Docker Compose, the memory given to Docker, the three images, the other
running containers and any container of the lab killed for lack of memory (OOM, exit 137), the .env file, then the
running stack (if it is started). Read-only, standard library only, Python 3.9+. Ends with READY or NOT READY.
"""
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
IMAGES = ["apache/airflow:3.4.0-python3.12", "postgres:19", "redis:7.2-bookworm"]
results = []


def report(ok, msg, hint="", warn=False):
    mark = "✓" if ok else ("!" if warn else "✗")
    results.append(ok or warn)
    print(f"  {mark} {msg}" + ("" if ok or not hint else f"\n      -> {hint}"))


def run(cmd):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return p.returncode, (p.stdout + p.stderr).strip()
    except (OSError, subprocess.TimeoutExpired) as e:
        return 1, str(e)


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


def emit_airflow(level, what, hint):
    report(level == "OK", what, hint, warn=level == "WARN")


def main():
    print("Airflow Vélib' lab: setup check\n")
    v = sys.version_info
    report(v >= (3, 9), f"Python {v.major}.{v.minor} for the lab scripts (check.py, catchup.py)",
           "install Python 3.12 (python.org or Homebrew) and run python3.12 check_env.py")
    if v < (3, 9):
        return finish()
    if not shutil.which("docker"):
        report(False, "Docker not found", "install Docker Desktop (Mac, Windows + WSL 2) or Docker Engine (Linux)")
        return finish()
    rc, out = run(["docker", "info", "--format", "{{json .}}"])
    if rc != 0:
        report(False, "Docker is installed but not running", "start Docker Desktop, wait for 'Engine running'")
        return finish()
    info = json.loads(out.splitlines()[-1]) if out.startswith("{") else {}
    report(True, f"Docker {info.get('ServerVersion', '?')} running")
    rc, out = run(["docker", "compose", "version", "--short"])
    m = re.match(r"v?(\d+)\.(\d+)", out or "")
    good = rc == 0 and m and (int(m.group(1)), int(m.group(2))) >= (2, 24)
    report(bool(good), f"Docker Compose {out or '?'} (2.24 or newer)",
           "update Docker Desktop / the compose plugin (compose.yaml uses 'required: false' for .env)")
    mem = info.get("MemTotal", 0) / 2 ** 30
    report(mem >= 4.5, f"{mem:.1f} GB of memory for Docker (Airflow needs 4 GB, 8 GB recommended)",
           "Docker Desktop -> Settings -> Resources -> Memory: 6 GB or more", warn=4 <= mem < 4.5)
    rc, out = run(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"])
    have = set(out.split())
    missing = [i for i in IMAGES if i not in have]
    report(not missing, "images pulled: " + ", ".join(IMAGES) if not missing else
           f"images not pulled yet: {', '.join(missing)}",
           "at home (about 3 GB): docker compose pull")
    killed = check_docker_memory(["docker", "compose"], HERE, emit_airflow)
    env = HERE / ".env"
    linux = platform.system() == "Linux"
    has_uid = env.exists() and "AIRFLOW_UID=" in env.read_text(encoding="utf-8", errors="replace")
    report(has_uid or not linux, ".env with AIRFLOW_UID" if has_uid else ".env without AIRFLOW_UID (fine on a Mac)",
           'echo "AIRFLOW_UID=$(id -u)" > .env   (Linux, WSL: otherwise the files of datalake/ belong to root)')
    sys.path.insert(0, str(HERE))
    import check
    try:
        with urllib.request.urlopen(check.BASE + "/api/v2/version", timeout=5) as r:
            ver = json.loads(r.read()).get("version")
        report(ver == "3.4.0", f"Airflow {ver} answers on {check.BASE} (log in: airflow / airflow)")
        h = json.loads(urllib.request.urlopen(check.BASE + "/api/v2/monitor/health", timeout=5).read())
        bad = [k for k in ("metadatabase", "scheduler", "triggerer", "dag_processor")
               if (h.get(k) or {}).get("status") != "healthy"]
        report(not bad, "scheduler, DAG processor, triggerer, database healthy",
               f"not healthy yet: {', '.join(bad)}; wait one minute, then docker compose ps")
    except Exception:  # noqa: BLE001
        if killed:  # a killed container already has its own FAIL/WARN line: the lab was started, it is not "not started"
            report(False, f"Airflow does not answer on {check.BASE}: a container of the lab was killed (see above)",
                   "stop your other Docker stacks, then docker compose up -d; wait one minute and run this check again")
            return finish()
        print(f"  · Airflow is not started yet on {check.BASE}: that is fine before the session.\n"
              "      -> in class: follow LAB.md, Episode 0 (docker compose up airflow-init, then up -d)")
    return finish()


def finish():
    ok = all(results)
    print("\nREADY" if ok else "\nNOT READY: fix the ✗ lines above, then run python3 check_env.py again")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
