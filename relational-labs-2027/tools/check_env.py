#!/usr/bin/env python3
"""Check that your machine is ready for the ISEP relational labs (2027).

Usage (from the labs-2027 folder):
    python3 tools/check_env.py              # Docker path, ready for Lab 1?
    python3 tools/check_env.py --lab 2      # also checks the Lab 2 database bank (Pebble Bank, 2,000,000 card payments of 2026)
    python3 tools/check_env.py --native     # native install: uses the psql on your PATH (host 127.0.0.1, port 5432)

Python 3.8+ standard library only. Exit code 0 = ready, 1 = something to fix (read the hints).
Teacher option: --compose "docker compose -p myproject" (or the env var LABS_COMPOSE) to target another compose project.
"""
import argparse
import os
import shlex
import shutil
import subprocess
import sys

LABS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OK, KO, WARN = "[ OK ]", "[FAIL]", "[WARN]"
failures = 0


def report(status, message, hint=None):
    global failures
    if status == KO:
        failures += 1
    print(f"{status} {message}")
    if hint and status != OK:
        print(f"       -> {hint}")


def run(cmd, timeout=60):
    try:
        p = subprocess.run(cmd, cwd=LABS_DIR, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
    except FileNotFoundError:
        return 127, "", f"{cmd[0]}: command not found"
    except subprocess.TimeoutExpired:
        return 124, "", "timeout"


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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lab", type=int, choices=(1, 2), default=1)
    ap.add_argument("--native", action="store_true", help="native PostgreSQL instead of Docker")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", default=os.environ.get("PG_PORT", "5432"))
    ap.add_argument("--compose", default=os.environ.get("LABS_COMPOSE", "docker compose"))
    ap.add_argument("--yes", action="store_true", help="stop the other running containers without asking")
    args = ap.parse_args()

    if args.native:
        if not shutil.which("psql"):
            report(KO, "psql not found on your PATH",
                   "add the PostgreSQL bin folder to PATH (install guide, part B)")
            return finish(args.lab)
        env = dict(os.environ, PGPASSWORD=os.environ.get("PGPASSWORD", "isep"))
        base = ["psql", "-h", args.host, "-p", str(args.port), "-U", "isep", "-d", "isep"]
    else:
        compose = shlex.split(args.compose)
        if not shutil.which(compose[0]):
            report(KO, "docker not found", "install Docker Desktop / Docker Engine (install guide, A.1)")
            return finish(args.lab)
        code, out, err = run(compose + ["version"])
        if code != 0:
            report(KO, "'docker compose' (v2) does not work", err or out)
            return finish(args.lab)
        report(OK, out.splitlines()[0])
        code, out, err = run(["docker", "info", "--format", "{{.ServerVersion}}"])
        if code != 0:
            report(KO, "the Docker daemon is not reachable",
                   "start Docker Desktop and wait for 'Engine running' (install guide, failure 5)")
            return finish(args.lab)
        report(OK, f"Docker engine {out}")
        code, out, err = run(compose + ["ps", "-a", "-q"])
        offer_to_stop_others(out.split() + [os.environ.get("COMPOSE_PROJECT_NAME", "")],
                             lambda lvl, what, hint: report({"OK": OK, "WARN": WARN}.get(lvl, KO), what, hint), 1)
        code, out, err = run(compose + ["ps", "--status", "running", "--format", "{{.Service}} {{.Health}}"])
        states = dict(line.split(" ", 1) if " " in line else (line, "") for line in out.splitlines())
        if "db" not in states:
            report(KO, "the 'db' container is not running", "run: docker compose up -d --wait")
            return finish(args.lab)
        if states["db"] != "healthy":
            report(KO, f"the 'db' container is '{states['db'] or 'unknown'}', not healthy",
                   "wait a few seconds, or read: docker compose logs db")
            return finish(args.lab)
        report(OK, "container 'db' is healthy")
        env = None
        base = compose + ["exec", "-T", "db", "psql", "-U", "isep", "-d", "isep"]

    def sql(query):
        try:
            p = subprocess.run(base + ["-X", "-At", "-c", query], cwd=LABS_DIR, env=env,
                               capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired:
            return 124, "", "timeout"
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()

    code, out, err = sql("SHOW server_version_num")
    if code != 0:
        report(KO, "cannot connect as isep to database isep",
               (err.splitlines() or ["?"])[-1] + "  (install guide, failure 4)")
        return finish(args.lab)
    major = int(out) // 10000
    if major >= 18:
        report(OK, f"PostgreSQL {major} (server_version_num {out})")
    elif major >= 16:
        report(WARN, f"PostgreSQL {major}: works, but Lab 2 question 2.6 (skip scan) needs 18")
    else:
        report(KO, f"PostgreSQL {major} is too old", "install PostgreSQL 19 (or use the Docker path)")

    code, out, err = sql("SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%', "
                         "EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')")
    if out == "t|t":
        report(OK, "pg_stat_statements is loaded and installed")
    else:
        report(KO if args.lab == 2 else WARN, "pg_stat_statements is not ready (needed in Lab 2, part 2)",
               "Docker: docker compose down -v && docker compose up -d --wait; native: install guide, part B")

    if not args.native:
        code, out, err = sql("SELECT pg_read_file('/labs/scripts/hospital-data.sql', 0, 1) IS NOT NULL")
        # pg_read_file needs superuser: isep is the superuser of the container, so this checks the /labs mount
        if code == 0 and out == "t":
            report(OK, "lab folder visible in the container at /labs")
        else:
            report(KO, "the lab folder is not mounted at /labs",
                   "run docker compose from the labs-2027 folder (where docker-compose.yml is)")

    if args.lab == 2:
        build = ("run: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql" if not args.native
                 else "run, from the labs-2027 folder: psql -U isep -d postgres -f scripts/lab2-bank.sql")
        code, out, err = sql("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'bank')")
        if out != "t":
            report(KO, "the Lab 2 database 'bank' does not exist yet (not started yet: Lab 2, step 0.1)", build)
            return finish(args.lab)
        bank = base[:-1] + ["bank"]
        try:
            p = subprocess.run(bank + ["-X", "-At", "-F", "|", "-c",
                                       "SELECT (SELECT count(*) FROM customers), (SELECT count(*) FROM accounts), "
                                       "(SELECT count(*) FROM card_payments), "
                                       "(SELECT count(*) FROM card_history WHERE payment_id <= 2000000), "
                                       "(SELECT count(*) FROM pg_extension WHERE extname = 'pg_stat_statements')"],
                               cwd=LABS_DIR, env=env, capture_output=True, text=True, timeout=120)
            out, err = (p.stdout or "").strip(), (p.stderr or "").strip()
        except subprocess.TimeoutExpired:
            out, err = "", "timeout"
        if out == "20011|20012|6039|2000000|1":
            report(OK, "database bank: 20,011 customers, 20,012 accounts, 6,039 card payments of January, "
                       "2,000,000 of 2026, pg_stat_statements installed")
        elif out.count("|") == 4:
            report(KO, f"database bank is incomplete (customers|accounts|card_payments|card_history|pg_stat_statements"
                       f" = {out})", build + "   (it rebuilds everything, about 30 s)")
        else:
            report(KO, "database bank cannot be read: " + ((err.splitlines() or ["?"])[-1]), build)
    return finish(args.lab)


def finish(lab):
    print()
    if failures:
        print(f"NOT READY for Lab {lab}: {failures} problem(s) above.")
        return 1
    print(f"READY for Lab {lab}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
