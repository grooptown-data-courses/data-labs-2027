"""Shared helpers for the Structured Streaming lab (bike stations). You do not need to edit this file."""
import os
import sys
import threading
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
TOPIC = "velib-stations"          # filled by the Kafka lab (ingest_data.py, replay of the PySpark-lab dataset)
LIVE_TOPIC = "velib-live"         # Part 0 only: a small topic that you feed live

# Same data folder as the PySpark lab (unzip velib-lab-data.zip in ./data, or set VELIB_DATA=/path/to/data).
DATA = Path(os.environ.get("VELIB_DATA", Path(__file__).resolve().parent / "data"))
RAW_INFO = str(DATA / "raw/stationfeed/station_information")      # the station reference data (name, capacity)

# Everything this lab writes goes under data/stream/ : layers (same convention as Day 1) and checkpoints.
STREAM = DATA / "stream"
FMT_STATUS = str(STREAM / "fmt/stationfeed/station_status")
FMT_REJECTED = str(STREAM / "fmt/stationfeed/station_status_rejected")
AGG_OCCUPANCY = str(STREAM / "agg/mobility/station_occupancy_hourly")
AGG_EVENTS = str(STREAM / "agg/mobility/station_empty_events")


def checkpoint(name: str) -> str:
    """One checkpoint folder per query: it is the memory of the query (offsets already processed + state)."""
    return str(STREAM / "_checkpoints" / name)


def kafka_package() -> str:
    """The Kafka connector is not inside PySpark: Spark downloads it from Maven Central the first time (needs internet).
    PySpark 4.x is built with Scala 2.13, PySpark 3.5 with Scala 2.12."""
    scala = "2.13" if int(pyspark.__version__.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{pyspark.__version__}"


def get_spark(app_name: str = "velib-streaming") -> SparkSession:
    """Local Spark session with the Kafka connector, all cores, Paris time zone (the data is Paris data)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)    # Python workers (pandas functions) = this Python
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

    def new_batches():
        """Every micro-batch finished since the last call (lastProgress alone skips batches that end within 0.5 s)."""
        nonlocal seen
        for p in query.recentProgress:
            if p["batchId"] > seen:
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
    print(f"[{label}] finished")
