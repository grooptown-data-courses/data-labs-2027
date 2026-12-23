"""Environment check of the lab "Agentic AI on a data platform" (2027). Read-only, standard library only.

    python check_env.py            # run it in the kit folder, venv active, after `pip install -r requirements.txt`

It checks, in this order, and prints PASS / WARN / FAIL with the exact fix line:
  1. Python >= 3.11 (google-adk and duckdb need it) and a venv is active;
  2. the packages of requirements.txt are installed at the pinned versions, and `agentlab` (the `-e .` line)
     is this folder's own `src/` copy;
  3. the `adk` and `pytest` your shell runs are the ones of THIS venv (a google-adk of another venv or a global
     install answers otherwise, with errors that say nothing about the cause); `adk --version` really runs;
  4. the offline warehouse `data/lab.duckdb` is built.
Exit code 1 when one check FAILs. `check_llm.py` then tests your LLM route (Part 0).
Same PATH logic as `venv_cli()` of the Rodez `environment-kit/check_all.py` and the dbt lab `check_env.py`.
"""
from __future__ import annotations   # this file must still run (and say "too old") on Python 3.9

import os
import re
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
MIN_PY = (3, 11)
COLOR = sys.stdout.isatty() and os.name != "nt"
TAG = {"PASS": "\033[32mPASS\033[0m", "WARN": "\033[33mWARN\033[0m", "FAIL": "\033[31mFAIL\033[0m"} if COLOR else {}
RESULTS: list[str] = []
VENV_BIN = Path(sys.prefix) / ("Scripts" if os.name == "nt" else "bin")
IN_VENV = sys.prefix != sys.base_prefix
ACTIVATE = ("source .venv/bin/activate" if os.name != "nt"
            else ".venv\\Scripts\\Activate.ps1   (cmd: .venv\\Scripts\\activate.bat)")


def record(status: str, label: str, detail: str = "", fix: str = "") -> None:
    RESULTS.append(status)
    print(f"  {TAG.get(status, status)}  {label}" + (f": {detail}" if detail else ""))
    if fix and status != "PASS":
        print(f"        fix: {fix}")


def same_file(a, b) -> bool:
    try:
        return Path(a).resolve() == Path(b).resolve()
    except OSError:
        return False


def check_python() -> bool:
    print("\n1. Python")
    v = sys.version_info
    ok = v >= MIN_PY
    record("PASS" if ok else "FAIL", f"Python >= {MIN_PY[0]}.{MIN_PY[1]}", f"{sys.version.split()[0]} ({sys.executable})",
           "delete .venv and recreate it with a newer Python: python3.12 -m venv .venv "
           "(macOS stock /usr/bin/python3 is 3.9: brew install python@3.12; Windows: py -3.12 -m venv .venv)")
    record("PASS" if IN_VENV else "FAIL", "a virtual environment is active", sys.prefix,
           f"python3 -m venv .venv, then {ACTIVATE} in THIS terminal")
    codespace_hint()
    return ok


def pins() -> list[tuple[str, str]]:
    out = []
    for line in (HERE / "requirements.txt").read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\s*([A-Za-z0-9_.\-\[\]]+)==([^\s#;]+)", line)
        if m:
            out.append((re.sub(r"\[.*\]", "", m.group(1)), m.group(2)))
    return out


def check_packages() -> None:
    print("\n2. Packages (requirements.txt)")
    import importlib.metadata as md
    fix = "python -m pip install -r requirements.txt   (use `python -m pip`, not a bare `pip` that may be another one)"
    missing, wrong = [], []
    for name, want in pins():
        try:
            have = md.version(name)
        except md.PackageNotFoundError:
            missing.append(name)
            continue
        if have != want:
            wrong.append(f"{name} {have} (pinned {want})")
    n = len(pins())
    if missing:
        record("FAIL", f"{n} pinned packages installed", "missing: " + ", ".join(missing), fix)
    elif wrong:
        record("WARN", f"{n} pinned packages at the tested versions", "; ".join(wrong),
               fix + "   (other versions may work, but the lab was tested with the pins)")
    else:
        record("PASS", f"{n} pinned packages at the tested versions")
    # the `-e .` line: agentlab must be importable and come from this folder's src/
    try:
        import agentlab  # noqa: PLC0415
        where = Path(agentlab.__file__).resolve()
        mine = (HERE / "src" / "agentlab").resolve()
        record("PASS" if mine in where.parents else "FAIL", "`agentlab` is this folder's src/ copy", str(where.parent),
               "run `python -m pip install -e .` in THIS folder (another kit or the solution was installed)")
    except ImportError as e:
        record("FAIL", "`agentlab` is installed (the `-e .` line)", str(e), "python -m pip install -e .")


def venv_cli(name: str, why: str) -> str | None:
    """The console script `name` the shell runs must be the one of THIS venv. Returns the copy to test, or None."""
    own = VENV_BIN / (name + ".exe" if os.name == "nt" else name)
    found = shutil.which(name)
    label = f"`{name}` on the PATH is the one of this venv ({why})"
    if IN_VENV and not own.exists():
        record("FAIL", label, f"{VENV_BIN} has no {name}",
               "python -m pip install -r requirements.txt   (use `python -m pip`, not a bare `pip`)")
        return None
    if not found:
        record("FAIL", label, "not on the PATH", f"activate the venv in this terminal ({ACTIVATE})")
        return None
    if IN_VENV and not same_file(found, own):
        record("FAIL", label, f"PATH gives {found}",
               f"activate the venv in THIS terminal ({ACTIVATE}); then `which {name}` (Windows: `where.exe {name}`) "
               f"must print {own} first; zsh/bash still showing the old one: run `hash -r`. "
               f"Fallback that always works: call it by its path, e.g. `{own} --version`")
        return str(own)
    record("PASS" if IN_VENV else "WARN", label, found,
           "" if IN_VENV else "no venv active: cannot tell whether this is the right one; activate the lab venv")
    return found


def check_clis() -> None:
    print("\n3. Commands your shell runs")
    adk = venv_cli("adk", "`adk web multi_agent`, Part II")
    venv_cli("pytest", "`pytest -q`")
    if adk:
        try:
            p = subprocess.run([adk, "--version"], capture_output=True, text=True, timeout=120)
            out = (p.stdout + p.stderr).strip().splitlines()
            record("PASS" if p.returncode == 0 else "FAIL", "`adk --version` runs", out[-1] if out else f"exit {p.returncode}",
                   "python -m pip install -r requirements.txt, then run this check again")
        except (OSError, subprocess.TimeoutExpired) as e:
            record("FAIL", "`adk --version` runs", str(e), "python -m pip install -r requirements.txt")


def check_data() -> None:
    print("\n4. Offline warehouse")
    db = HERE / "data" / "lab.duckdb"
    record("PASS" if db.exists() else "WARN", "data/lab.duckdb is built", str(db.relative_to(HERE)),
           "python data/make_offline_db.py")


def main() -> int:
    print(f"Environment check, lab 'Agentic AI on a data platform' ({HERE.name}/)")
    if check_python():
        check_packages()
        check_clis()
        check_data()
    fails, warns = RESULTS.count("FAIL"), RESULTS.count("WARN")
    print(f"\n{'READY' if not fails else 'NOT READY'}: {RESULTS.count('PASS')} PASS, {warns} WARN, {fails} FAIL"
          + ("" if fails else ". Next: `python check_llm.py` (Part 0)."))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
