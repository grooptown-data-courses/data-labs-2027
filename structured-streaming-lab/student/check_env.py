"""Run this FIRST:  python check_env.py   (about 1-2 minutes the first time: Spark downloads the Kafka connector).
It tells you what is missing for the Structured Streaming lab, and the exact command that fixes each FAIL line.
Read-only: it never changes a topic or a file. Last line READY (exit code 0) or NOT READY (exit code 1)."""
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
if sys.version_info < (3, 11):
    print(f"  FAIL Python 3.11 or newer  (this is {platform.python_version()}: LAB.md Setup step 1, "
          "recreate the venv with python3.12 -m venv .venv)")
    sys.exit("\nNOT READY: fix the Python first, then run this script again.")
if sys.prefix == sys.base_prefix:
    print("  NOTE no virtual environment is active (LAB.md Setup step 1: source .venv/bin/activate)")
py_ok = True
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
for mod in ("pandas", "pyarrow", "confluent_kafka"):
    try:
        m = __import__(mod)
        report(f"{mod} is installed", True, m.__version__)
    except ImportError:
        report(f"{mod} is installed", False, "run: pip install -r requirements.txt   (" +
               ("fill_topic.py and live_producer.py need it)" if mod == "confluent_kafka" else "Part 3 needs it)"))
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
report("dataset unzipped in ./data (same zip as Day 1)", n_raw == 573, f"{n_raw} JSON files found, expected 573" + (
    "" if n_raw == 573 else ": run python -m zipfile -e velib-lab-data.zip data"))

host, port = os.environ.get("BOOTSTRAP", "127.0.0.1:9092").rsplit(":", 1)
try:
    socket.create_connection((host, int(port)), timeout=3).close()
    report("Kafka broker answers", True, f"{host}:{port}")
    broker = True
except OSError:
    report("Kafka broker answers", False, f"nothing at {host}:{port}: not started yet. Start the Kafka lab broker: "
           "cd ../../kafka-lab-velib-2027 && docker compose up -d   (LAB.md Setup step 4)")
    broker = False

topics_ok = False
if broker and n_raw == 573:
    try:
        import kafka_feed as kf
        state, detail = kf.topic_state()
        topics_ok = state == "replay" or state.startswith("replay_x")
        fix = {"missing": "run: python fill_topic.py", "empty": "run: python fill_topic.py",
               "other": "run: python fill_topic.py  (it offers to recreate the topic with the replay only)"}
        report(f"topic {kf.TOPIC} holds the replay (114 000 messages)", topics_ok,
               detail + ("" if topics_ok else ": " + fix.get(state, "run: python fill_topic.py")))
        if state.startswith("replay_x"):
            print("  NOTE the replay was sent more than once: fine, the watermark of Part 1 drops the copies")
        live = kf.LIVE_TOPIC in kf.topics()
        report(f"topic {kf.LIVE_TOPIC} exists (Part 0)", live, "" if live else "run: python fill_topic.py")
        topics_ok = topics_ok and live
    except SystemExit as exc:          # kafka_feed stops with a message (no client, no broker)
        report("Kafka topics", False, (str(exc).splitlines() or ["kafka_feed stopped"])[0])
    except Exception as exc:           # noqa: BLE001 - e.g. a KafkaException: one FAIL line, never a stack trace
        report("Kafka topics", False, f"{type(exc).__name__}: {str(exc)[:150]}")

if pyspark and java and py_ok and broker and topics_ok:
    try:
        from common import BOOTSTRAP, TOPIC, get_spark
        spark = get_spark("check-env")
        spark.sparkContext.setLogLevel("ERROR")
        n = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", TOPIC).load().count()
        report(f"Spark (with its Kafka connector) reads topic {TOPIC}", n >= 114000, f"{n} messages")
        spark.stop()
    except Exception as exc:    # noqa: BLE001 - show any problem to the student
        report("Spark starts and loads the Kafka connector", False, str(exc).splitlines()[0][:150] +
               "  (no internet? LAB.md 'If something goes wrong', VELIB_KAFKA_JARS)")
elif pyspark and java and broker:
    print("  SKIP Spark + Kafka connector test: fix the FAIL lines above first")

print("\nREADY. All good, you can start." if ok else
      "\nNOT READY: fix the FAIL lines above, then run this script again (or call the teacher).")
sys.exit(0 if ok else 1)
