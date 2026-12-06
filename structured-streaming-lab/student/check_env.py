"""Run this FIRST:  python check_env.py   (about 1-2 minutes the first time: Spark downloads the Kafka connector).
It tells you what is missing for the Structured Streaming lab."""
import os
import platform
import shutil
import socket
import subprocess
import sys
from pathlib import Path

ok = True


def report(label, good, detail=""):
    global ok
    ok = ok and good
    print(("  OK   " if good else "  FAIL ") + label + (f"  ({detail})" if detail else ""))


print("Checking your machine for the Structured Streaming lab...")
print(f"  Python: {sys.executable}")
py_ok = sys.version_info >= (3, 9)
try:
    import pyspark
    from importlib.metadata import metadata
    need = (metadata("pyspark")["Requires-Python"] or ">=3.9").replace(">=", "").split(",")[0]
    py_ok = sys.version_info[:2] >= tuple(int(x) for x in need.split(".")[:2])
    report(f"Python {need} or newer (needed by pyspark {pyspark.__version__})", py_ok, platform.python_version())
    report("pyspark is installed", True, pyspark.__version__)
except ImportError:
    pyspark = None
    report("pyspark is installed", False, "run: pip install -r requirements.txt")
for mod in ("pandas", "pyarrow"):
    try:
        m = __import__(mod)
        report(f"{mod} is installed", True, m.__version__)
    except ImportError:
        report(f"{mod} is installed", False, "run: pip install -r requirements.txt   (Part 3 needs it)")
try:
    import pyarrow
    if pyspark and int(pyspark.__version__.split(".")[0]) == 3 and int(pyarrow.__version__.split(".")[0]) >= 15:
        report("pyarrow compatible with PySpark 3.5", False,
               "Part 3 fails with this pair: pip install pyspark==3.5.10 pandas==2.1.4 pyarrow==14.0.2 'numpy<2'")
except ImportError:
    pass

java = shutil.which("java")
if java:
    out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    major = int(out.split('"')[1].split(".")[0]) if '"' in out else 0
    need_java = 17 if pyspark and int(pyspark.__version__.split(".")[0]) >= 4 else 8
    report(f"Java {need_java} or newer", major >= need_java, out)
else:
    report("Java is installed", False, "Spark needs a JDK: install Temurin/OpenJDK 17 and reopen the terminal")

here = Path(__file__).resolve().parent
data_dir = Path(os.environ.get("VELIB_DATA", here / "data"))
n_raw = len(list((data_dir / "raw").rglob("*.json"))) if (data_dir / "raw").exists() else 0
report("dataset unzipped in ./data (same zip as Day 1)", n_raw == 573, f"{n_raw} JSON files found, expected 573")

host, port = os.environ.get("BOOTSTRAP", "127.0.0.1:9092").split(":")
try:
    socket.create_connection((host, int(port)), timeout=3).close()
    report("Kafka broker answers", True, f"{host}:{port}")
    broker = True
except OSError:
    report("Kafka broker answers", False, "start it: docker compose up -d  (in the Kafka lab folder)")
    broker = False

if pyspark and java and py_ok and broker:
    try:
        from pyspark.sql import functions as F
        from common import BOOTSTRAP, LIVE_TOPIC, MESSAGE_SCHEMA, TOPIC, get_spark
        spark = get_spark("check-env")
        spark.sparkContext.setLogLevel("ERROR")
        for topic, minimum in ((TOPIC, 114000), (LIVE_TOPIC, 0)):
            try:
                df = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", topic).load()
                n = df.count()
                report(f"Spark reads topic {topic}", n >= minimum, f"{n} messages" + ("" if n >= minimum else
                       f", expected {minimum}: run the Kafka lab exercise 1 as a replay of the dataset"))
                if topic == TOPIC and n >= minimum:
                    # Anything that is not a poll of the replay (own exercise-1 messages, live polls, a typed "hello")
                    # changes the numbers of Parts 1-3: count it now rather than discover it in check_results.py.
                    day = F.substring(F.col("m.polled_at"), 1, 10)
                    foreign = (df.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
                               .filter(F.col("m.station_id").isNull() | F.col("m.polled_at").isNull()
                                       | ~day.isin("2026-11-16", "2026-11-17")).count())
                    report(f"topic {topic} holds only the replay", foreign == 0, f"{foreign} other messages" + (
                        "" if foreign == 0 else ": recreate the topic and replay it (Kafka lab README, 'Before the break')"))
                    if foreign == 0 and n != minimum:
                        print(f"  NOTE {n} messages = the replay sent more than once: fine, the watermark drops the copies")
            except Exception as exc:    # noqa: BLE001 - show any problem to the student
                msg = str(exc).splitlines()[0][:150]
                report(f"Spark reads topic {topic}", False, msg + ("" if "UnknownTopic" not in msg else "  -> create the topic, see LAB.md"))
        spark.stop()
    except Exception as exc:    # noqa: BLE001
        report("Spark starts and loads the Kafka connector", False, str(exc).splitlines()[0][:150])

print("\nAll good, you can start." if ok else "\nSomething is missing: fix the FAIL lines above, then run this script again (or call the teacher).")
