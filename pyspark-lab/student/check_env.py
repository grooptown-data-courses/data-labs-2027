"""Run this FIRST:  python check_env.py   (it takes ~20 seconds and tells you what is missing)."""
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

ok = True


def report(label, good, detail=""):
    global ok
    ok = ok and good
    print(("  OK   " if good else "  FAIL ") + label + (f"  ({detail})" if detail else ""))


print("Checking your machine for the PySpark lab...")
print(f"  Python: {sys.executable}")
py_ok = sys.version_info >= (3, 9)
try:
    import pyspark
    from importlib.metadata import metadata
    need = (metadata("pyspark")["Requires-Python"] or ">=3.9").replace(">=", "").split(",")[0]
    need_py = tuple(int(x) for x in need.split(".")[:2])
    py_ok = sys.version_info[:2] >= need_py
    report(f"Python {need} or newer (needed by pyspark {pyspark.__version__})", py_ok, platform.python_version())
    report("pyspark is installed", True, pyspark.__version__)
except ImportError:
    pyspark = None
    report("pyspark is installed", False, "run: pip install pyspark")

java = shutil.which("java")
if java:
    out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    major = int(out.split('"')[1].split(".")[0]) if '"' in out else 0
    need_java = 17 if pyspark and int(pyspark.__version__.split(".")[0]) >= 4 else 8
    report(f"Java {need_java} or newer", major >= need_java,
           out if major >= need_java else out + " -> install Temurin/OpenJDK 17, reopen the terminal (check: java -version)")
else:
    report("Java is installed", False, "Spark needs a JDK: install Temurin/OpenJDK 17 and reopen the terminal")

here = Path(__file__).resolve().parent
data_dir = Path(os.environ.get("VELIB_DATA", here / "data"))
n_raw = len(list((data_dir / "raw").rglob("*.json"))) if (data_dir / "raw").exists() else 0
report("dataset unzipped in ./data", n_raw == 573, f"{n_raw} JSON files found, expected 573")

if pyspark and java and py_ok:
    try:
        from common import get_spark
        spark = get_spark("check-env")
        total = spark.range(1, 1001).selectExpr("sum(id)").first()[0]
        report("Spark starts and computes", total == 500500, f"sum(1..1000) = {total}")
        print(f"  Spark UI would be on http://localhost:{spark.sparkContext.uiWebUrl.split(':')[-1]}")
        spark.stop()
    except Exception as exc:    # noqa: BLE001 - we want to show any problem to the student
        report("Spark starts and computes", False, str(exc).splitlines()[0][:120])

print("\nAll good, you can start." if ok else "\nSomething is missing: fix the FAIL lines above, then run this script again (or call the teacher).")
