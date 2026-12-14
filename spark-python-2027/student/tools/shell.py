"""The PySpark shell of the lab (Part 1 and 2.3):   python -i tools/shell.py      (from the student/ folder)

Starts Spark with the lab settings (local[4], 2 GB, Paris time), then leaves you at the Python prompt >>> with:
  spark, sc   the SparkSession and the SparkContext
  F           pyspark.sql.functions
  lake        the path of your lake (data/datalake)
  timed(fn)   runs fn() and prints how long it took, e.g. timed(df.count)
Quit with exit() (or Ctrl-D). Your variables are lost when you quit.
"""
import os
import sys
import time
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)          # Python workers = this Python (the venv)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from java_check import need_java  # noqa: E402  (Spark 4 needs Java 17+: see tools/java_check.py)
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402,F401  (for you, at the prompt)

HERE = Path(__file__).resolve().parent.parent
lake = os.environ.get("LAKE", str(HERE / "data" / "datalake"))

need_java()
spark = (SparkSession.builder
         .master(os.environ.get("SPARK_MASTER", "local[4]"))
         .appName("isep-s13")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.session.timeZone", "Europe/Paris")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.log.level", "WARN")
         .getOrCreate())
sc = spark.sparkContext


def timed(fn):
    """timed(df.count) or timed(lambda: df.show()): runs it and prints the elapsed time."""
    t = time.perf_counter()
    out = fn()
    print(f"Time taken: {(time.perf_counter() - t) * 1000:.0f} ms")
    return out


port = sc.uiWebUrl.rsplit(":", 1)[-1] if sc.uiWebUrl else "4040"
print(f"\nSpark {spark.version} ready (master {sc.master}). Spark UI: http://localhost:{port}")
print(f"lake = {lake!r}   (also: spark, sc, F, timed)\n")
