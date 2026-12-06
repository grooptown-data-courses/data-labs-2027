#!/usr/bin/env python3
"""Check that your machine is ready for the ISEP relational labs (2027).

Usage (from the labs-2027 folder):
    python3 tools/check_env.py              # Docker path, ready for Lab 1?
    python3 tools/check_env.py --lab 2      # also checks the Lab 2 tables (emp: 14 rows, emp_big: 2,000,000 rows)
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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lab", type=int, choices=(1, 2), default=1)
    ap.add_argument("--native", action="store_true", help="native PostgreSQL instead of Docker")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", default=os.environ.get("PG_PORT", "5432"))
    ap.add_argument("--compose", default=os.environ.get("LABS_COMPOSE", "docker compose"))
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
        report(KO, f"PostgreSQL {major} is too old", "install PostgreSQL 18 (or use the Docker path)")

    code, out, err = sql("SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%', "
                         "EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')")
    if out == "t|t":
        report(OK, "pg_stat_statements is loaded and installed")
    else:
        report(KO if args.lab == 2 else WARN, "pg_stat_statements is not ready (needed in Lab 2, part 2)",
               "Docker: docker compose down -v && docker compose up -d --wait; native: install guide, part B")

    if not args.native:
        code, out, err = sql("SELECT pg_read_file('/labs/scripts/creation.sql', 0, 1) IS NOT NULL")
        # pg_read_file needs superuser: isep is the superuser of the container, so this checks the /labs mount
        if code == 0 and out == "t":
            report(OK, "lab folder visible in the container at /labs")
        else:
            report(KO, "the lab folder is not mounted at /labs",
                   "run docker compose from the labs-2027 folder (where docker-compose.yml is)")

    if args.lab == 2:
        code, out, err = sql("SELECT (SELECT count(*) FROM emp)::text || '|' || (SELECT count(*) FROM dept)::text")
        if out == "14|4":
            report(OK, "emp has 14 rows and dept 4")
        else:
            report(KO, "the Lab 1 tables are missing or not in their clean state",
                   "run: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-reset.sql")
        code, out, err = sql("SELECT count(*) FROM emp_big")
        if out == "2000000":
            report(OK, "emp_big has 2,000,000 rows")
        else:
            report(KO, "emp_big is missing or incomplete",
                   "run: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-big-table.sql")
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
