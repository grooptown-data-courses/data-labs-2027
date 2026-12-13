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
