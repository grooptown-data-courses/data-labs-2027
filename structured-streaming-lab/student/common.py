"""Shared helpers for the Structured Streaming lab (bike stations). You do not need to edit this file."""
import json
import os
import sys

if sys.version_info < (3, 11):
    sys.exit(f"This lab needs Python 3.11 or newer, this is Python {sys.version.split()[0]}.\n"
             "Follow LAB.md, Setup step 1: create the venv with a newer Python (e.g. python3.12 -m venv .venv).")
import threading
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
TOPIC = "velib-stations"          # the replay of the dataset: python fill_topic.py (or the Kafka lab, exercise 1)
LIVE_TOPIC = "velib-live"         # Part 0 only: fed live by python live_producer.py

# Same data folder as the PySpark lab (unzip velib-lab-data.zip in ./data, or set VELIB_DATA=/path/to/data).
DATA = Path(os.environ.get("VELIB_DATA", Path(__file__).resolve().parent / "data"))
RAW_INFO = str(DATA / "raw/stationfeed/station_information")      # the station reference data (name, capacity)

# Everything this lab writes goes under data/stream/ : layers (same convention as Day 1) and checkpoints.
STREAM = DATA / "stream"
FMT_STATUS = str(STREAM / "fmt/stationfeed/station_status")
FMT_REJECTED = str(STREAM / "fmt/stationfeed/station_status_rejected")
AGG_OCCUPANCY = str(STREAM / "agg/mobility/station_occupancy_hourly")
AGG_EVENTS = str(STREAM / "agg/mobility/station_empty_events")


RESULTS = DATA / "lab_results.json"   # what your scripts record (record(...)), read by check_results.py


def record(step: str, value) -> None:
    """Save the result of a lab step so that check_results.py can check it (given lines in the part scripts)."""
    try:
        results = json.loads(RESULTS.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        results = {}
    results[step] = value
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    RESULTS.write_text(json.dumps(results, indent=1, sort_keys=True, default=str), encoding="utf-8")
    print(f"[lab] step {step} recorded   (python check_results.py tells you if it is right)", flush=True)


def forget(prefixes) -> None:
    """Remove the recorded steps whose id starts with one of the prefixes (reset.py)."""
    try:
        results = json.loads(RESULTS.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return
    RESULTS.write_text(json.dumps({k: v for k, v in results.items() if not k.startswith(tuple(prefixes))},
                                  indent=1, sort_keys=True), encoding="utf-8")


def todo(step: str, *values):
    """Stop the script with a friendly message (no traceback) while a `None  # TODO` of `step` is still empty."""
    if any(v is None for v in values):
        print(f"\n>>> TODO {step} is still empty: write it (LAB.md, step {step}; hints under the step), then run "
              f"this script again. python check_results.py shows where you are.")
        raise SystemExit(0)
    return values[0] if len(values) == 1 else values


def ask(question: str) -> bool:
    """y/N question. LAB_YES=1 answers yes; with no terminal the answer is no."""
    if os.environ.get("LAB_YES") == "1":
        print(f"{question} [y/N] y (LAB_YES=1)")
        return True
    if not sys.stdin.isatty():
        print(f"{question} [y/N] n (no terminal: set LAB_YES=1 to answer yes)")
        return False
    return input(f"{question} [y/N] ").strip().lower() in ("y", "yes", "o", "oui")


def need_fmt() -> None:
    """Part 2 reads the fmt table of Part 1. Missing: say it and offer the catch-up (it asks first)."""
    if Path(FMT_STATUS).exists() and any(Path(FMT_STATUS).rglob("*.parquet")):
        return
    print("\n>>> Part 2 reads the fmt table written by Part 1 (data/stream/fmt/...): it is not there yet.\n"
          "    Best: finish Part 1 (python part1_kafka_to_fmt.py, python check_results.py 1).\n"
          "    Short of time: python catchup.py 2 writes the reference fmt table (your Part 1 code is not touched).")
    if ask("Run the catch-up now (python catchup.py 2)?"):
        import catchup
        catchup.run(2, confirm=False)
        print()
    else:
        raise SystemExit(0)


def checkpoint(name: str) -> str:
    """One checkpoint folder per query: it is the memory of the query (offsets already processed + state)."""
    return str(STREAM / "_checkpoints" / name)


def kafka_package() -> str:
    """The Kafka connector is not inside PySpark: Spark downloads it from Maven Central the first time (needs internet).
    PySpark 4.x is built with Scala 2.13, PySpark 3.5 with Scala 2.12."""
    scala = "2.13" if int(pyspark.__version__.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{pyspark.__version__}"


def need_java() -> None:
    """PySpark 4 needs Java 17+. Active Java older but a JDK 17+ installed: use it for this script (one [lab] line).
    No JDK 17+ at all: stop with one clear line and the install command, before Java prints a stack trace
    (UnsupportedClassVersionError, JAVA_GATEWAY_EXITED). Same check as in the PySpark lab (find_java.py)."""
    from find_java import install_hint, use_good_java
    minimum = 17 if int(pyspark.__version__.split(".")[0]) >= 4 else 8
    major = use_good_java(minimum)
    if not major or major < minimum:
        sys.exit(f"[lab] Spark needs Java {minimum} or newer; this machine has "
                 f"{'Java ' + str(major) if major else 'no Java'} and no JDK {minimum}+ was found.\n"
                 f"      Install one: {install_hint()}\n      python check_env.py tells you when it is fine.")


def get_spark(app_name: str = "velib-streaming") -> SparkSession:
    """Local Spark session with the Kafka connector, all cores, Paris time zone (the data is Paris data)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)    # Python workers (pandas functions) = this Python
    need_java()
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        # Fixed ONCE per checkpoint (state is split in this many pieces): changing it later breaks existing checkpoints.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")                   # the default 1 GB makes Parquet writers complain
    )
    jars = os.environ.get("VELIB_KAFKA_JARS")                  # offline fallback: a folder of the connector's jars
    if jars:
        builder = builder.config("spark.jars", ",".join(str(p) for p in sorted(Path(jars).glob("*.jar"))))
    else:
        builder = builder.config("spark.jars.packages", kafka_package())
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# One message of topic velib-stations (written by the Kafka lab, exercise 1). Note: the key is the station id too.
MESSAGE_SCHEMA = T.StructType([
    T.StructField("station_id", T.StringType()),          # a string in the message, a long everywhere else
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("is_renting", T.IntegerType()),
    T.StructField("polled_at", T.StringType()),           # event time, ISO text: "2026-11-16T08:05:00"
])

INFO_SCHEMA = T.StructType([
    T.StructField("lastUpdatedOther", T.LongType()),
    T.StructField("data", T.StructType([T.StructField("stations", T.ArrayType(T.StructType([
        T.StructField("station_id", T.LongType()),
        T.StructField("name", T.StringType()),
        T.StructField("capacity", T.IntegerType()),
    ])))])),
])


def load_station_info(spark):
    """Static reference data (a normal DataFrame, not a stream): station_id, name, capacity."""
    return (
        spark.read.schema(INFO_SCHEMA).option("recursiveFileLookup", "true").json(RAW_INFO)
        .select(F.explode("data.stations").alias("s")).select("s.*")
    )


def watch(query, label=None):
    """Wait for a streaming query to finish and print one line per micro-batch.
    CRASH_AFTER=N python partX.py  stops the query after N micro-batches (Part 4: simulate a crash, then restart)."""
    label = label or query.name or "query"
    crash_after = int(os.environ.get("CRASH_AFTER", "0"))
    seen = -1
    listener = None
    stop_now = threading.Event()
    if crash_after:
        # A listener hears "batch N finished" right after Spark commits it, so the stop lands while batch N+1 is still
        # running (planned at most, never committed). Polling alone (every 0.5 s) sometimes let batch N+1 commit too.
        from pyspark.sql.streaming import StreamingQueryListener

        class _CrashAfter(StreamingQueryListener):
            def onQueryStarted(self, event): pass
            def onQueryIdle(self, event): pass
            def onQueryTerminated(self, event): pass

            def onQueryProgress(self, event):
                p = event.progress
                if str(p.id) == str(query.id) and p.batchId + 1 >= crash_after:
                    stop_now.set()

        listener = _CrashAfter()
        SparkSession.builder.getOrCreate().streams.addListener(listener)

    first = {}

    def new_batches():
        """Every micro-batch finished since the last call (lastProgress alone skips batches that end within 0.5 s)."""
        nonlocal seen
        for p in query.recentProgress:
            if p["batchId"] > seen:
                if not first:
                    first.update(batch=p["batchId"], rows=p["numInputRows"])
                seen = p["batchId"]
                wm = p.get("eventTime", {}).get("watermark", "-")
                print(f"[{label}] batch {seen:3d}  input rows {p['numInputRows']:6d}  watermark {wm}", flush=True)
                if crash_after and seen + 1 >= crash_after:
                    return True
        return False

    while query.isActive:
        if stop_now.wait(0.5):                                 # wakes up at once when the listener fires
            query.stop()                                       # stop first, print after (printing takes time)
            new_batches()
            print(f"[{label}] CRASH_AFTER={crash_after}: stopping the query here (simulated crash)")
            break
        if new_batches():                                      # fallback (listener added after the batch ended)
            print(f"[{label}] CRASH_AFTER={crash_after}: stopping the query here (simulated crash)")
            query.stop()
            break
    else:
        new_batches()                                          # the batches that ended after the last check
    if listener is not None:
        SparkSession.builder.getOrCreate().streams.removeListener(listener)
    if query.exception():
        raise query.exception()
    if label == "fmt":                                         # Part 4: evidence of the crash and of the restart
        if crash_after:
            record("4.crash", seen + 1)                        # batches finished before the simulated crash
        elif first.get("batch", 0) > 0:
            prepared = _recorded().get("4.prepared")           # crash_before_commit.py was run before this restart
            record("4.resume", first["batch"])
            if prepared is not None and first["batch"] == prepared:
                record("4.replayed_rows", first["rows"])       # the batch that was written but not committed
    print(f"[{label}] finished")


def _recorded():
    try:
        return json.loads(RESULTS.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}
