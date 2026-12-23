"""Run this FIRST, before the class:   python tools/check_env.py      (from the student/ folder, venv activated)

It takes about 30 seconds. The last line is READY, or NOT READY followed by the list of what is missing.
It checks: Python version, pyspark (and that no other Spark hides it, nor another `spark-submit` on the PATH), pandas + pyarrow, Java 17+ (and, if the active Java is older, a JDK 17+ already installed: export line or install command), the Python workers, the dataset,
free disk space, a write into data/, the Spark UI port, and a real Spark job (with a Python UDF).
"""
import os
import platform
import shutil
import socket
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

HERE = Path(__file__).resolve().parent.parent          # the student/ folder
WANT_PYSPARK = "4.3.0"                                   # = requirements.txt
missing: list[str] = []


def report(label: str, good: bool, detail: str = "", fix: str = "", warn_only: bool = False) -> bool:
    tag = "OK  " if good else ("WARN" if warn_only else "FAIL")
    print(f"  {tag} {label}" + (f"  ({detail})" if detail else ""))
    if not good and fix:
        print(f"       -> {fix}")
    if not good and not warn_only:
        missing.append(label)
    return good


print(f"Checking this machine for the ISEP S13 Spark lab ({platform.system()} {platform.machine()})")
print(f"  Python used: {sys.executable}")

# ---- 1. Python and pyspark -----------------------------------------------------------------------------------
in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix) or os.environ.get("LAB_DOCKER") == "1"  # set by compose.yaml
report("running inside a virtual environment", in_venv, "" if in_venv else "system Python",
       "python -m venv .venv, activate it, then pip install -r requirements.txt (LAB.md Part 0)", warn_only=True)
codespace_hint()
try:
    import pyspark
    from importlib.metadata import PackageNotFoundError, metadata
    try:
        need = metadata("pyspark")["Requires-Python"] or ">=3.11"
    except PackageNotFoundError:   # a pyspark found through PYTHONPATH (e.g. a Spark distribution) has no pip metadata
        need = ">=3.11"            # = what pyspark 4.3.0 declares
    need = need.replace(">=", "").split(",")[0]
    need_py = tuple(int(x) for x in need.split(".")[:2])
    py_ok = report(f"Python {need} or newer (asked by pyspark {pyspark.__version__})", sys.version_info[:2] >= need_py,
                   platform.python_version(), "install Python 3.12, recreate the venv with it")
    report(f"pyspark {WANT_PYSPARK} installed", pyspark.__version__ == WANT_PYSPARK, pyspark.__version__,
           "pip install -r requirements.txt (another version may give other plans and numbers than the lab)",
           warn_only=pyspark.__version__.split(".")[0] == "4")
except ImportError:
    pyspark = None
    py_ok = False
    report("pyspark installed", False, "not found in this Python", "activate the venv, then: pip install -r requirements.txt")
# pandas + pyarrow: the pandas UDF of Q6 needs both; without them plain Python UDFs also lose their Arrow optimisation.
for mod, pin in (("pandas", "2.3.3"), ("pyarrow", "26.0.1")):
    try:
        ver = __import__(mod).__version__
        report(f"{mod} installed", True, ver if ver == pin else f"{ver}, requirements.txt pins {pin}")
    except ImportError:
        report(f"{mod} installed", False, "not found in this Python", "activate the venv, then: pip install -r requirements.txt")

# Another Spark on the machine (SPARK_HOME) would be used instead of the one inside pyspark: version mismatch.
spark_home = os.environ.get("SPARK_HOME")
if pyspark is not None:
    own = Path(pyspark.__file__).resolve().parent
    # pip install (venv and Docker fallback): no SPARK_HOME. A Spark distribution: SPARK_HOME and pyspark = $SPARK_HOME/python/pyspark.
    good = not spark_home or Path(spark_home).resolve() in (own, own.parent.parent)
    report("SPARK_HOME unset (the Spark inside pyspark is used)", good, f"SPARK_HOME={spark_home}" if spark_home else "",
           "unset SPARK_HOME (Windows: remove it from the environment variables), reopen the terminal")
# The `spark-submit` typed in a terminal (LAB.md Part 2) must be the venv's own, not one of another Spark/venv found
# first on the PATH (same check as dbt-lab-2027/student/check_env.py section 3). tools/run_job.py is not concerned:
# it always calls the spark-submit inside pyspark. Only a warning, since run_job.py is the default route.
if pyspark is not None and sys.prefix != getattr(sys, "base_prefix", sys.prefix):
    venv_bin = Path(sys.prefix) / ("Scripts" if os.name == "nt" else "bin")
    own = venv_bin / ("spark-submit.cmd" if os.name == "nt" else "spark-submit")
    found = shutil.which("spark-submit")
    try:
        same = bool(found) and Path(found).resolve() == own.resolve()
    except OSError:
        same = False
    activate = ("source .venv/bin/activate" if os.name != "nt"
                else ".venv\\Scripts\\Activate.ps1   (cmd: .venv\\Scripts\\activate.bat)")
    if not own.exists():
        report("`spark-submit` of this venv", False, f"{venv_bin} has no spark-submit",
               "python -m pip install -r requirements.txt  (or always use python tools/run_job.py)", warn_only=True)
    else:
        report("`spark-submit` on the PATH is the one of this venv", same, found or "not on the PATH",
               f"activate the venv in THIS terminal ({activate}); then `which spark-submit` (Windows: `where.exe spark-submit`) "
               f"must print {own} first; zsh/bash still showing the old one: run `hash -r`. "
               f"Or call it by its path: {own}, or use python tools/run_job.py", warn_only=True)
for var in ("PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON"):
    val = os.environ.get(var)
    if val:
        try:
            out = subprocess.run([val, "-c", "import sys; print('%d.%d' % sys.version_info[:2])"],
                                 capture_output=True, text=True, timeout=20).stdout.strip()
        except OSError:
            out = "not runnable"
        same = out == "%d.%d" % sys.version_info[:2]
        report(f"{var} runs the same Python version as the driver", same, f"{val} -> {out}",
               f"unset {var} (the lab scripts set it to this Python), or point it at the venv's python")

# ---- 2. Java ---------------------------------------------------------------------------------------------------
# Checked BEFORE any Spark start, with find_java.py (same file as the Rodez PySpark lab): one FAIL line + the fix,
# never a Java stack trace. The lab scripts switch to an installed JDK 17+ by themselves (tools/java_check.py).
from find_java import active_java, export_line, find_jdk, install_hint  # noqa: E402

java, major, how = active_java()
java_home = os.environ.get("JAVA_HOME")
java_ok = bool(major and major >= 17)
where = f"$JAVA_HOME = {java_home}" if how == "JAVA_HOME" else f"{java or 'no java'} on the PATH"
if java_ok:
    report("Java 17 or newer (Spark 4 needs it)", True, f"Java {major}, {where}")
    if major > 21:
        report("Java version verified with Spark 4.3 (17 or 21)", False, f"Java {major}",
               "if Spark fails to start, install Java 17 and set JAVA_HOME to it", warn_only=True)
else:
    home, v = find_jdk(17)
    active = (f"active Java is {major}: " if major
              else ("JAVA_HOME points to no java: " if how == "JAVA_HOME" else ""))
    report("Java 17 or newer (Spark 4 needs it)", False, f"{active}{where}")
    if home:
        print(f"       -> Java {v} is already installed: copy this line into this terminal, then run check_env.py again:\n"
              f"            {export_line(home)}\n"
              f"          (The lab scripts also switch to it by themselves; the line makes it permanent for this terminal.)")
    else:
        print(f"       -> No Java 17+ on this machine. Install one:\n"
              f"            {install_hint()}")

# ---- 3. Windows only: winutils (Hadoop's helper to write files on Windows) ------------------------------------
if os.name == "nt":
    hh = os.environ.get("HADOOP_HOME")
    good = bool(hh) and Path(hh, "bin", "winutils.exe").exists()
    report("HADOOP_HOME\\bin\\winutils.exe present (Windows)", good, f"HADOOP_HOME={hh}",
           "writing Parquet (Part 2) may fail without it: see LAB.md Part 0 'Windows', or use WSL2 / the Docker route",
           warn_only=True)

# ---- 4. Dataset, disk, write test, port --------------------------------------------------------------------------
lake = Path(os.environ.get("LAKE", HERE / "data" / "datalake"))
fmt = lake / "formatted" / "velib"
n_status = len(list((fmt / "StationStatus").rglob("*.parquet"))) if fmt.exists() else 0
n_info = len(list((fmt / "StationInformation").rglob("*.parquet"))) if fmt.exists() else 0
report("dataset unzipped in data/datalake", (n_status, n_info) == (570, 2),
       f"{n_status} StationStatus + {n_info} StationInformation Parquet files, expected 570 + 2",
       "from student/, run: python -m zipfile -e ../dataset/velib-formatted-lake.zip data (LAB.md Part 0)")
free_gb = shutil.disk_usage(HERE).free / 1e9
report("2 GB free on the disk", free_gb >= 2, f"{free_gb:.1f} GB free", "free some disk space")
try:
    probe = lake.parent / ".write_test"
    probe.parent.mkdir(parents=True, exist_ok=True)
    probe.write_text("ok")
    probe.unlink()
    report("data/ is writable", True)
except OSError as exc:
    report("data/ is writable", False, str(exc)[:100], "work in a folder you own (not a synced/locked folder)")
port = int(os.environ.get("UI_PORT", "4040"))
with socket.socket() as s:
    free = s.connect_ex(("127.0.0.1", port)) != 0
report(f"port {port} free for the Spark UI", free, "" if free else "in use",
       "another Spark is running (close it); or Spark will take 4041", warn_only=True)

# ---- 5. A real Spark job, with a Python worker ---------------------------------------------------------------------
if pyspark is not None and py_ok and java_ok:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if java_home is None and java:
        os.environ["JAVA_HOME"] = str(Path(java).resolve().parent.parent)
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
        spark = (SparkSession.builder.master("local[2]").appName("check_env")
                 .config("spark.log.level", "ERROR").config("spark.ui.showConsoleProgress", "false").getOrCreate())
        total = spark.range(1000).selectExpr("sum(id)").first()[0]
        report("Spark starts and computes in the JVM", total == 499500, f"sum(0..999) = {total}")
        plus_one = F.udf(lambda x: x + 1, "long")
        got = spark.range(3).select(plus_one("id").alias("y")).collect()
        report("Python workers run (a Python UDF)", [r.y for r in got] == [1, 2, 3], str([r.y for r in got]))
        if n_status:
            rows = spark.read.option("recursiveFileLookup", "true").parquet(str(fmt / "StationStatus")).count()
            report("Spark reads the dataset", rows == 114000, f"{rows} rows, expected 114000")
        print(f"  info Spark {spark.version}, UI of a running job: {spark.sparkContext.uiWebUrl}")
        spark.stop()
    except Exception as exc:  # noqa: BLE001 - show any problem to the student
        report("Spark starts", False, str(exc).strip().splitlines()[0][:160] if str(exc).strip() else type(exc).__name__,
               "read the FAIL lines above; else show this message to the teacher")
else:
    report("Spark starts", False, "skipped: fix Python / pyspark / Java first")

print()
if missing:
    print("NOT READY: missing or broken -> " + "; ".join(missing))
    sys.exit(1)
print("READY")
