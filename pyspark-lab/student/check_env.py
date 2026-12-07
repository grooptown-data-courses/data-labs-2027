"""Run this FIRST:  python check_env.py   (about 20 seconds; it tells you what is missing and how to fix it).
Docker route:      docker compose run --rm --service-ports lab python check_env.py
Order of the checks: Python, pyspark, Java (BEFORE Spark starts), dataset, then a real Spark start in a separate
process, so that a Java problem gives you one clear line here, never a Java stack trace."""
import os
import platform
import re
import subprocess
import sys
from pathlib import Path

from find_java import active_java, export_line, find_jdk, install_hint

HERE = Path(__file__).resolve().parent
ok = True


def report(label, good, detail="", fix=""):
    global ok
    ok = ok and good
    print(("  OK   " if good else "  FAIL ") + label + (f"  ({detail})" if detail else ""))
    if fix and not good:
        for line in fix.splitlines():
            print("         " + line)


print("Checking your machine for the PySpark lab...")
if os.environ.get("LAB_DOCKER"):
    print("  Docker route: you are inside the lab container (Python, Java and PySpark come with the image).")
print(f"  Python: {sys.executable}")

# 1. Python + pyspark
need_py, pyspark = (3, 9), None
try:
    import pyspark
    from importlib.metadata import metadata
    need = (metadata("pyspark")["Requires-Python"] or ">=3.9").replace(">=", "").split(",")[0]
    need_py = tuple(int(x) for x in need.split(".")[:2])
    report(f"Python {need} or newer (needed by pyspark {pyspark.__version__})", sys.version_info[:2] >= need_py,
           platform.python_version(), "delete .venv and recreate it with python3.12 (LAB.md Setup), or use Docker")
    report("pyspark is installed", True, pyspark.__version__)
except ImportError:
    in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
    report("pyspark is installed", False, "not started yet" if not in_venv else "not in this venv",
           "follow the Setup section of LAB.md (Docker route, or venv + pip install -r requirements.txt)"
           if not in_venv else "run: python -m pip install -r requirements.txt")
py_ok = sys.version_info[:2] >= need_py

# 2. Java, checked BEFORE any Spark start
need_java = 17 if pyspark is None or int(pyspark.__version__.split(".")[0]) >= 4 else 8
java, major, how = active_java()
java_ok = bool(major and major >= need_java)
where = f"$JAVA_HOME = {os.environ.get('JAVA_HOME')}" if how == "JAVA_HOME" else f"{java or 'no java'} on the PATH"
if java_ok:
    report(f"Java {need_java} or newer", True, f"Java {major}, {where}")
else:
    home, v = find_jdk(need_java)
    active = f"active Java is {major}: " if major else ("JAVA_HOME points to no java: " if how == "JAVA_HOME" else "")
    if home:
        fix = (f"Java {v} is already installed: copy this line into this terminal, then run check_env.py again:\n"
               f"    {export_line(home)}\n"
               f"(The lab scripts also switch to it by themselves; the line makes it permanent for this terminal.)")
    else:
        fix = f"No Java {need_java}+ on this machine. Install one:\n    {install_hint()}\nor use the Docker route."
    report(f"Java {need_java} or newer", False, f"{active}{where}", fix)

# 3. dataset
data_dir = Path(os.environ.get("VELIB_DATA", HERE / "data"))
n_raw = len(list((data_dir / "raw").rglob("*.json"))) if (data_dir / "raw").exists() else 0
unzip = ("docker compose run --rm lab python -m zipfile -e velib-lab-data.zip data" if os.environ.get("LAB_DOCKER")
         else "python -m zipfile -e velib-lab-data.zip data")
report("dataset unzipped in ./data", n_raw == 573, f"{n_raw} JSON files found, expected 573",
       f"put velib-lab-data.zip next to LAB.md, then: {unzip}" if n_raw == 0 else "delete data/ and unzip again")

# 4. a real Spark start, in a child process (its Java output is captured, never shown raw)
PROBE = ("from common import get_spark\n"
         "s = get_spark('check-env')\n"
         "print('SUM', s.range(1, 1001).selectExpr('sum(id)').first()[0])\n"
         "print('UI', s.sparkContext.uiWebUrl)\n"
         "s.stop()\n")


def explain(text):
    if "UnsupportedClassVersionError" in text:
        return "Spark found a Java older than 17 (UnsupportedClassVersionError): fix the Java line above"
    if "JAVA_GATEWAY_EXITED" in text or "Java gateway process exited" in text:
        return "Java did not start (JAVA_GATEWAY_EXITED): check the Java line above, or use the Docker route"
    if "winutils" in text or "HADOOP_HOME" in text:
        return "Windows without winutils: use the Docker route or WSL"
    lines = [ln.strip() for ln in text.splitlines() if re.search(r"Error|Exception", ln)]
    return (lines[-1] if lines else (text.strip().splitlines() or ["no output"])[-1])[:160]


if pyspark and py_ok and java_ok:
    try:
        run = subprocess.run([sys.executable, "-c", PROBE], cwd=HERE, capture_output=True, text=True, timeout=240)
        out = run.stdout + run.stderr
        total = re.search(r"^SUM (\d+)", run.stdout, re.M)
        good = run.returncode == 0 and total and int(total.group(1)) == 500500
        report("Spark starts and computes", bool(good),
               f"sum(1..1000) = {total.group(1)}" if good else explain(out))
        ui = re.search(r"^UI \S+:(\d+)", run.stdout, re.M)
        if good and ui:
            port = os.environ.get("LAB_UI_PORT", ui.group(1)) if os.environ.get("LAB_DOCKER") else ui.group(1)
            print(f"  Spark UI: http://localhost:{port} while a lab script runs"
                  + (" (Docker: only with --service-ports)" if os.environ.get("LAB_DOCKER") else ""))
    except subprocess.TimeoutExpired:
        report("Spark starts and computes", False, "no answer after 4 minutes: close other apps, or call the teacher")
else:
    print("  SKIP Spark start test (fix the FAIL lines above first)")
    ok = False

print("\nAll good, you can start." if ok else
      "\nSomething is missing: fix the FAIL lines above, then run this script again (or call the teacher).")
sys.exit(0 if ok else 1)
