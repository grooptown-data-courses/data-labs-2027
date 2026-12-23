"""Pre-flight check of the dbt lab (DuckDB version). Uses only the Python standard library until duckdb is found.

Run it from the student folder, with the lab virtual environment ACTIVATED:
    python check_env.py
Teachers: send this file + requirements.txt to the school a week before and ask them to run it on one machine.
Exit code 0 = ready. Nothing here needs the network, a cloud account or admin rights.
"""
import importlib.metadata as md
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path


def codespace_hint(indent="      "):
    """#1477 (fix-900): a GitHub Codespace made with the default configuration of the student repository has the
    tools but no lab venv. Print the commands that set this lab up (.devcontainer/setup_lab.sh). Silent elsewhere."""
    if os.environ.get("CODESPACES") != "true" or sys.prefix != getattr(sys, "base_prefix", sys.prefix):
        return
    for lab in Path(__file__).resolve().parents:
        if (lab.parent / ".devcontainer" / "setup_lab.sh").is_file():
            print(indent + "In this codespace, set the lab up with these commands, then run this check again:")
            print(indent + "  cd " + str(lab.parent))
            print(indent + "  bash .devcontainer/setup_lab.sh " + lab.name)
            print(indent + "  (then the cd and source lines it prints)")
            return

HERE = Path(__file__).resolve().parent
PROJECT = HERE / "velib_dbt"
problems, warnings = [], []


def ok(msg):
    print(f"[ OK ] {msg}")


def bad(msg, fix):
    problems.append(msg)
    print(f"[FAIL] {msg}\n       fix: {fix}")


def warn(msg):
    warnings.append(msg)
    print(f"[WARN] {msg}")


# 1. Python ---------------------------------------------------------------------------------------------
v = sys.version_info
print(f"Python {platform.python_version()} at {sys.executable} ({platform.system()} {platform.machine()})")
if (3, 10) <= (v.major, v.minor) <= (3, 14):
    ok("Python version is supported by dbt-core 1.12 (3.10 to 3.14)")
else:
    bad(f"Python {v.major}.{v.minor} is not supported (dbt-core 1.12 needs 3.10 to 3.14)",
        "install Python 3.12 (python.org or the school's software centre) and recreate the venv")
if sys.prefix == sys.base_prefix:
    warn("no virtual environment is active: create one (python -m venv .venv) and activate it before pip install")
    codespace_hint()

# 2. Packages pinned in requirements.txt ----------------------------------------------------------------
pins = {}
req = HERE / "requirements.txt"
if req.exists():
    for line in req.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if "==" in line:
            name, version = line.split("==", 1)
            pins[name.strip()] = version.strip()
for name, wanted in pins.items():
    try:
        got = md.version(name)
    except md.PackageNotFoundError:
        bad(f"{name} is not installed", "pip install -r requirements.txt   (with the venv activated)")
        continue
    if got == wanted:
        ok(f"{name} {got}")
    else:
        warn(f"{name} {got} installed, the lab was tested with {wanted} (probably fine; if not: pip install -r requirements.txt)")

# 3. The dbt command ------------------------------------------------------------------------------------
# The `dbt` your shell runs must be the one of THIS venv. Otherwise another dbt (a global install, another
# project's venv) runs and fails with errors that say nothing about the cause (e.g. "No module named
# dbt_semantic_interfaces"). Seen in a student run on macOS, 2026-12-06.
venv_bin = Path(sys.prefix) / ("Scripts" if os.name == "nt" else "bin")
venv_dbt = venv_bin / ("dbt.exe" if os.name == "nt" else "dbt")
ACTIVATE = ("source .venv/bin/activate" if os.name != "nt"
            else ".venv\\Scripts\\Activate.ps1   (cmd: .venv\\Scripts\\activate.bat)")
dbt = shutil.which("dbt")


def same_file(a, b):
    try:
        return Path(a).resolve() == Path(b).resolve()
    except OSError:
        return False


if sys.prefix != sys.base_prefix and not venv_dbt.exists():
    bad(f"dbt is not installed in this venv ({venv_bin} has no dbt)",
        "python -m pip install -r requirements.txt   (use `python -m pip`, not a bare `pip` that may be another one)")
    dbt = None
elif not dbt:
    bad("the `dbt` command is not on the PATH", f"activate the venv ({ACTIVATE}) and reinstall")
elif sys.prefix != sys.base_prefix and not same_file(dbt, venv_dbt):
    bad(f"the `dbt` on your PATH is {dbt}, not the one of this venv ({venv_dbt})",
        f"activate the venv in THIS terminal ({ACTIVATE}); then `which dbt` (Windows: `where.exe dbt`) "
        f"must print {venv_dbt} first. zsh/bash still showing the old one: run `hash -r` (zsh: `rehash`). "
        f"Fallback that always works: call it by its path, e.g. `{venv_dbt} debug`")
    dbt = str(venv_dbt)  # still test the venv's own dbt below
if dbt:
    try:
        out = subprocess.run([dbt, "--version"], capture_output=True, text=True, timeout=120,
                             env={**os.environ, "DO_NOT_TRACK": "1"})
        text = out.stdout + out.stderr
        if "duckdb" in text.lower():
            ok(f"`dbt --version` works and lists the duckdb adapter ({dbt})")
        else:
            bad("`dbt --version` does not list the duckdb adapter", "pip install -r requirements.txt")
    except (OSError, subprocess.TimeoutExpired) as e:
        bad(f"`dbt --version` failed: {e}", "reinstall: pip install --force-reinstall -r requirements.txt")

# 4. DuckDB works offline (Parquet + time zones are built in) -------------------------------------------
try:
    import duckdb
    con = duckdb.connect()
    paris = con.execute("select (to_timestamp(1794783624) at time zone 'Europe/Paris')::varchar").fetchone()[0]
    if paris.startswith("2026-11-16 00:00:24"):
        ok(f"duckdb {duckdb.__version__}: time zones work offline (first poll = {paris} Paris time)")
    else:
        bad(f"duckdb time zone conversion gives {paris}", "report it to the teacher (ICU extension problem)")
    landing = PROJECT / "data" / "landing"
    for table, rows in [("station_status", 114000), ("station_information", 198)]:
        f = landing / f"{table}.parquet"
        if not f.exists():
            bad(f"dataset file missing: {f}", "unzip the whole lab kit again (the data/landing folder is part of it)")
            continue
        n = con.execute(f"select count(*) from '{f.as_posix()}'").fetchone()[0]
        if n == rows:
            ok(f"{f.name}: {n} rows")
        else:
            bad(f"{f.name}: {n} rows, expected {rows}", "download the lab kit again")
except ImportError:
    bad("duckdb is not installed", "pip install -r requirements.txt")
except Exception as e:  # noqa: BLE001 - e.g. a damaged Parquet file: one FAIL line and the verdict, no stack trace
    bad(f"duckdb check failed: {type(e).__name__}: {str(e)[:150]}", "download the lab kit again; else show this line to the teacher")

# 5. Project folder and profile -------------------------------------------------------------------------
if (PROJECT / "dbt_project.yml").exists():
    ok(f"dbt project found: {PROJECT}")
    if (PROJECT / "profiles.yml").exists():
        ok("velib_dbt/profiles.yml exists")
    else:
        warn("velib_dbt/profiles.yml does not exist yet: copy profiles.yml.example to profiles.yml (step 0.4)")
    try:
        probe = PROJECT / ".write_test"
        probe.write_text("ok")
        probe.unlink()
        ok("the project folder is writable (dbt writes target/, logs/ and velib.duckdb there)")
    except OSError as e:
        bad(f"cannot write in {PROJECT}: {e}", "copy the lab kit to a folder you own (home, Desktop), not a network share")
else:
    bad(f"no dbt project at {PROJECT}", "run this script from the student folder of the lab kit")

if " " in str(HERE) or not str(HERE).isascii():
    warn("the path contains spaces or accents: it works, but quote it in commands (\"...\")")

print()
if problems:
    print(f"NOT READY: {len(problems)} problem(s), {len(warnings)} warning(s).")
    sys.exit(1)
print(f"READY ({len(warnings)} warning(s)). Next: cd velib_dbt, then dbt debug.")
