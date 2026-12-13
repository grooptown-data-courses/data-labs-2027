"""Check that your machine is ready for the ELK lab 2027. Run it BEFORE the session, and again at the start.

    python tools/check_env.py              # ISEP lab (episodes 1-6)
    python tools/check_env.py --advanced   # + what the advanced lab needs (trial licence, ML memory, Agent Builder)
    python tools/check_env.py --python     # SETUP step 1: only the Python version (run it BEFORE pip install)

Works with the local Docker Compose stack (reads compose/.env) or Elastic Cloud (ES_URL, KIBANA_URL,
ES_API_KEY). Prints OK / WARN / FAIL lines and exits 1 if anything FAILs.
Local stack: also WARNs about other running containers (they share Docker's memory) and FAILs when a container of
the lab was killed for lack of memory (OOMKilled, exit 137). Never prints a secret.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAB / "student"))
# labenv is imported in main(), AFTER the Python check: it stops on Python < 3.10.

FAILS: list[str] = []


def line(status: str, what: str, detail: str = "") -> None:
    print(f"[{status:<4}] {what}" + (f": {detail}" if detail else ""))
    if status == "FAIL":
        FAILS.append(what)


def get(url: str, headers: dict) -> tuple[int, dict | str]:
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read().decode()
            try:
                return r.status, json.loads(body)
            except json.JSONDecodeError:
                return r.status, body
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:300]
    except (urllib.error.URLError, OSError) as e:
        return 0, str(e)


def dig(d, *keys, default=None):
    """d[k1][k2]... without KeyError/TypeError: Kibana and Elasticsearch answer partial JSON while a node is down."""
    for k in keys:
        if not isinstance(d, dict) or k not in d:
            return default
        d = d[k]
    return d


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


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--advanced", action="store_true")
    p.add_argument("--python", action="store_true", help="only check the Python version (SETUP step 1)")
    p.add_argument("--yes", action="store_true", help="stop the other running Docker containers without asking")
    a = p.parse_args()

    # 1. Python and client
    v = sys.version_info
    line("OK" if v >= (3, 10) else "FAIL", "Python >= 3.10", f"{v.major}.{v.minor}.{v.micro}"
         + ("" if v >= (3, 10) else " -> delete .venv, create it again with a newer python (SETUP.md step 1),"
            " e.g. python3.12 -m venv .venv"))
    if a.python:
        print("\nPython OK: now pip install \"elasticsearch>=9.5,<10\" (SETUP.md step 2)" if not FAILS
              else "\nNOT READY: do NOT pip install with this Python (SETUP.md step 1)")
        sys.exit(1 if FAILS else 0)
    if FAILS:  # labenv (imported below) stops on Python < 3.10: give the verdict here
        print(f"\nNOT READY: {len(FAILS)} failure(s): " + ", ".join(FAILS))
        sys.exit(1)
    try:
        import elasticsearch
        ver = elasticsearch.__versionstr__
        line("OK" if ver.startswith("9.") else "FAIL", "elasticsearch Python client 9.x", ver)
    except ImportError:
        line("FAIL", "elasticsearch Python client 9.x", 'pip install "elasticsearch>=9.5,<10"')

    # 2. Docker (only for the local stack)
    import labenv  # noqa: E402  (here, not at the top: see above)

    try:
        s = labenv.settings()
    except SystemExit:
        line("FAIL", "compose/.env exists", "not started yet: follow SETUP.md Option 1 "
             "(cd compose && python make_env.py && docker compose up -d), or export ES_URL + ES_API_KEY (Option 2)")
        if shutil.which("docker"):  # before the start: other stacks would share Docker's memory with Elasticsearch
            lab = subprocess.run(["docker", "compose", "ps", "-a", "-q"], cwd=LAB / "compose", capture_output=True, text=True)
            offer_to_stop_others(lab.stdout.split() if lab.returncode == 0 else [], line, 6 if a.advanced else 5)
        print(f"\nNOT READY: {len(FAILS)} failure(s): " + ", ".join(FAILS))
        sys.exit(1)
    local = "127.0.0.1" in s["es_url"] or "localhost" in s["es_url"]
    killed = False  # a container of the local stack killed for lack of memory (then the hints below say so)
    if local:
        if shutil.which("docker"):
            try:
                mem = int(subprocess.run(["docker", "info", "--format", "{{.MemTotal}}"], capture_output=True,
                                         text=True, timeout=20).stdout.strip() or 0)
                need = 6 if a.advanced else 5
                gb = mem / 1024 ** 3
                line("OK" if gb >= need else "WARN", f"Docker memory >= {need} GB", f"{gb:.1f} GB"
                     + ("" if gb >= need else " (Docker Desktop > Settings > Resources)"))
            except (subprocess.SubprocessError, ValueError) as e:
                line("WARN", "docker info", str(e)[:120])
        else:
            line("FAIL", "docker on PATH", "install Docker Desktop / Docker Engine (SETUP.md)")
        env_file = Path(labenv.os.environ.get("LAB_ENV_FILE", labenv.DEFAULT_ENV_FILE))
        line("OK" if env_file.exists() else "FAIL", "compose/.env exists", "" if env_file.exists()
             else "cd compose && python make_env.py")
        if shutil.which("docker"):  # the containers of THIS stack: project name from the same .env as labenv
            compose = ["docker", "compose"] + (["--env-file", str(env_file)] if env_file.exists() else [])
            killed = check_docker_memory(compose, LAB / "compose", line)

    # 3. Elasticsearch
    h = labenv.auth_header(s)
    st, root = get(s["es_url"] + "/", h)
    es_up = False
    if st != 200 or not isinstance(root, dict):
        line("FAIL", f"Elasticsearch at {s['es_url']}", f"HTTP {st} {str(root)[:150]}"
             + (" (a container of the lab was killed, see above: stop other stacks, then docker compose up -d)"
                if killed else ""))
    else:
        es_up = True
        ver = dig(root, "version", "number", default="?")
        line("OK" if str(ver).startswith("9.") else "FAIL", "Elasticsearch 9.x", ver)
        st, hl = get(s["es_url"] + "/_cluster/health", h)
        status = dig(hl, "status", default="?")
        line("OK" if st == 200 and status in ("green", "yellow") else "FAIL", "cluster health",
             status if st == 200 else f"HTTP {st}")
        st, lic = get(s["es_url"] + "/_license", h)
        ltype = dig(lic, "license", "type", default="?") if st == 200 else "?"
        if a.advanced:
            ok = ltype in ("trial", "enterprise", "platinum")
            line("OK" if ok else "FAIL", "licence for semantic_text / RRF / local ML", ltype
                 + ("" if ok else " (needs trial: docker compose down -v && up -d resets a local trial)"))
        else:
            line("OK", "licence", ltype)
        if a.advanced:
            st, ml = get(s["es_url"] + "/_ml/info", h)
            mb = dig(ml, "limits", "total_ml_memory", default="0mb") if st == 200 else None
            if isinstance(mb, str):
                try:
                    val = float(mb[:-2]) * (1024 if mb.endswith("gb") else 1) if mb[-2:] in ("mb", "gb") else 0
                except ValueError:
                    val = 0
                line("OK" if val >= 1500 else "WARN", "ML memory for multilingual-e5-small (~1.5 GB)", mb
                     + ("" if val >= 1500 else " (python make_env.py --advanced --force, then down -v / up -d)"))
            else:
                line("WARN", "ML info", f"HTTP {st}")

    # 4. Kibana
    st, ks = get(s["kibana_url"] + "/api/status", h)
    kver = dig(ks, "version", "number")
    klevel = dig(ks, "status", "overall", "level")
    if st == 200 and isinstance(ks, dict) and kver and es_up:
        line("OK", f"Kibana at {s['kibana_url']}", f"{kver} {klevel or '?'}")
        if a.advanced:
            st2, _ = get(s["kibana_url"] + "/api/agent_builder/tools", {**h, "kbn-xsrf": "x"})
            line("OK" if st2 == 200 else "WARN", "Agent Builder API", f"HTTP {st2}")
    elif st and not es_up:  # Kibana answers (200 at first, then 503 "unavailable") while Elasticsearch is down (#913)
        line("FAIL", f"Kibana at {s['kibana_url']}", f"Kibana up (HTTP {st}) but Elasticsearch unreachable: fix Elasticsearch first"
             + (" (a container of the lab was killed, see above: stop other stacks, then docker compose up -d)"
                if killed else " (docker compose ps; docker compose up -d)"))
    elif st == 200:
        line("WARN", f"Kibana at {s['kibana_url']}", f"HTTP 200 but no version in /api/status (level {klevel or '?'}):"
             " wait 1 min and run this check again")
    else:
        line("FAIL", f"Kibana at {s['kibana_url']}", f"HTTP {st} " + (
            "(a container of the lab was killed, see above: stop other stacks, then docker compose up -d)"
            if killed else "(Kibana takes 1-2 min to start)"))

    # 5. Data
    zips = [LAB / "data" / "velib-lab-data.zip", LAB.parent / "pyspark-lab" / "dataset" / "velib-lab-data.zip"]
    found = next((z for z in zips if z.exists()), None)
    line("OK" if found else "FAIL", "velib-lab-data.zip", str(found.relative_to(LAB.parent)) if found
         else "copy it to data/ (see SETUP.md)")
    for f in ("station_information_2026-11-23.json", "tickets.json", "judgments.json"):
        line("OK" if (LAB / "data" / f).exists() else "FAIL", f"data/{f}")

    kb = s["kibana_url"].replace("127.0.0.1", "localhost")
    print(f"\nYour links: Kibana {kb} (user elastic, password in compose/.env) · Dev Tools {kb}/app/dev_tools#/console"
          f" · Discover {kb}/app/discover")
    print("\nREADY" if not FAILS else f"\nNOT READY: {len(FAILS)} failure(s): " + ", ".join(FAILS))
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
