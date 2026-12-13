"""Shared helpers for the PySpark lab (bike stations). You do not need to edit this file."""
import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from find_java import use_good_java

# Everything lives under ./data (unzip velib-lab-data.zip next to this file). Override with VELIB_DATA=/other/path
DATA = Path(os.environ.get("VELIB_DATA", Path(__file__).resolve().parent / "data"))

# Layer / group / entity paths (same convention as the data lake lesson: <layer>/<group>/<entity>/<dateVersion>)
RAW_STATUS = str(DATA / "raw/stationfeed/station_status")      # a folder of daily sub-folders: read it with recursiveFileLookup
RAW_INFO = str(DATA / "raw/stationfeed/station_information")
FMT_STATUS = str(DATA / "fmt/stationfeed/station_status")
FMT_REJECTED = str(DATA / "fmt/stationfeed/station_status_rejected")
FMT_INFO = str(DATA / "fmt/stationfeed/station_information")
AGG_OCCUPANCY = str(DATA / "agg/mobility/station_occupancy_hourly")
AGG_PROFILE = str(DATA / "agg/mobility/network_hourly_profile")
AGG_EVENTS = str(DATA / "agg/mobility/station_empty_events")


def get_spark(app_name: str = "velib-lab") -> SparkSession:
    """Local Spark session: all cores of this machine, Paris time zone (the data is Paris data)."""
    # Python workers (used by UDFs) must run the SAME Python as this script, not whatever `python3` is first in the PATH
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # PySpark 4 needs Java 17+: if the active Java is older but a JDK 17+ is installed, use it (one line printed)
    use_good_java(17)
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.sql.shuffle.partitions", "8")   # default 200 is far too many for a laptop and 100 k rows
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.execution.pythonUDF.arrow.enabled", "false")   # plain UDFs: no PyArrow needed (and no warning)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # PySpark 4 logs every SQL error a 2nd time as a multi-KB JSON line before the traceback: keep only the traceback
    for name in ("DataFrameQueryContextLogger", "SQLQueryContextLogger"):
        logging.getLogger(name).setLevel(logging.CRITICAL)
    return spark


# Results of the steps that write no table (1.2 counts, 2.3 top station, 3.5 holes...): each part script records
# them here, `check_results.py` reads them. Delete the file to start again from zero.
RESULTS = DATA / "lab_results.json"


def record(step: str, value) -> None:
    """Save the result of a lab step (e.g. record("1.2", [572, 2])) so that `check_results.py` can check it."""
    import json
    try:
        results = json.loads(RESULTS.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        results = {}
    results[step] = value
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    RESULTS.write_text(json.dumps(results, indent=1, sort_keys=True, default=str), encoding="utf-8")
    print(f"[lab] step {step} recorded: {value}   (python check_results.py tells you if it is right)")


def todo(step: str, *values):
    """Stop the script with a friendly message (no traceback) while a `None  # TODO` of `step` is still empty.
    Returns the value (or the values) unchanged: `n = todo("1.2", n)`."""
    if any(v is None for v in values):
        print(f"\n>>> TODO {step} is still empty: write it (LAB.md, Step {step}: skeleton under 'Do', hints after the steps), then run "
              f"this script again (python check_results.py shows where you are).")
        raise SystemExit(0)
    return values[0] if len(values) == 1 else values


def need(path: str, made_by: str, part: int = None) -> None:
    """Stop with one clear line (no Java stack trace) when an earlier part has not written the table this part reads,
    after offering the catch-up (catchup.py: reference Part 1 tables, asks first, never deletes your files)."""
    if Path(path).exists():
        return
    shown = Path(path).relative_to(DATA) if Path(path).is_relative_to(DATA) else path
    print(f"\n>>> This part reads {shown}, written by {made_by}: it is not there yet.\n"
          f"    Finish {made_by} first (python check_results.py shows what is missing), "
          f"or catch up now: python catchup.py {part or 2}")
    if part is not None:
        from catchup import catch_up
        if catch_up(part) and Path(path).exists():
            print("    caught up: this part goes on.\n")
            return
    raise SystemExit(1)


def wait_for_enter(message: str) -> None:
    """Keep Spark (and its UI) alive until you press Enter. Skipped when nobody can press Enter (Google Colab
    `!python ...`, a script run with < /dev/null, LAB_NO_WAIT=1)."""
    message = message.replace("localhost:4040", f"localhost:{os.environ.get('LAB_UI_PORT', '4040')}")  # Docker UI_PORT
    if os.environ.get("LAB_NO_WAIT") or not sys.stdin or not sys.stdin.isatty():
        print(message.split(", then press Enter")[0] + " (no terminal: not waiting)")
        return
    try:
        input(message)
    except EOFError:
        pass


# One poll of the feed = one JSON file:
# {"lastUpdatedOther": <epoch s>, "ttl": 3600, "data": {"stations": [ {station record}, ... ]}}
STATION_STATUS = T.StructType([
    T.StructField("station_id", T.LongType()),
    T.StructField("stationCode", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_bikes_available_types", T.ArrayType(T.StructType([
        T.StructField("mechanical", T.IntegerType()),
        T.StructField("ebike", T.IntegerType()),
    ]))),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("is_installed", T.IntegerType()),
    T.StructField("is_renting", T.IntegerType()),
    T.StructField("is_returning", T.IntegerType()),
    T.StructField("last_reported", T.LongType()),
])

STATUS_SCHEMA = T.StructType([
    T.StructField("lastUpdatedOther", T.LongType()),
    T.StructField("ttl", T.IntegerType()),
    T.StructField("data", T.StructType([T.StructField("stations", T.ArrayType(STATION_STATUS))])),
    T.StructField("_corrupt_record", T.StringType()),     # Spark puts unparsable files here (mode PERMISSIVE)
])

STATION_INFO = T.StructType([
    T.StructField("station_id", T.LongType()),
    T.StructField("stationCode", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("capacity", T.IntegerType()),
])

INFO_SCHEMA = T.StructType([
    T.StructField("lastUpdatedOther", T.LongType()),
    T.StructField("data", T.StructType([T.StructField("stations", T.ArrayType(STATION_INFO))])),
])
