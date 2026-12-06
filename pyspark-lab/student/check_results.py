"""Compare the Parquet files YOU wrote with the expected values:  python check_results.py
Run it after each part: parts you have not done yet show SKIP, which is fine."""
import json
from pathlib import Path

from pyspark.sql import functions as F

from common import AGG_EVENTS, AGG_OCCUPANCY, AGG_PROFILE, FMT_INFO, FMT_REJECTED, FMT_STATUS, get_spark

expected = json.loads((Path(__file__).resolve().parent / "checkpoints.json").read_text(encoding="utf-8"))
spark = get_spark("check-results")
spark.sparkContext.setLogLevel("ERROR")
failures = 0
checked = 0


def check(label, actual, wanted):
    global failures, checked
    checked += 1
    good = actual == wanted
    failures += not good
    print(("  OK   " if good else "  FAIL ") + label + ("" if good else f"   you have {actual}, expected {wanted}"))


def exists(path):
    return Path(path).exists()


print("Part 1: raw -> fmt")
if exists(FMT_STATUS):
    fmt = spark.read.parquet(FMT_STATUS)
    check("fmt rows", fmt.count(), expected["fmt_rows"])
    per_date = {r["date"].isoformat(): {"polls": r["polls"], "rows": r["rows"]}
                for r in fmt.groupBy("date").agg(F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).collect()}
    check("polls and rows per date", dict(sorted(per_date.items())), expected["fmt_per_date"])
    check("no duplicate (station, poll)", fmt.count() - fmt.dropDuplicates(["station_id", "polled_at"]).count(), 0)
    wanted_cols = {"station_id", "polled_at", "bikes", "docks", "is_renting", "date"}   # names used by Parts 2-3
    check("column names used by Parts 2-3", sorted(wanted_cols - set(fmt.columns)), [])
else:
    print("  SKIP fmt/stationfeed/station_status not found")
if exists(FMT_REJECTED):
    rej = {r["reject_reason"]: r["count"] for r in spark.read.parquet(FMT_REJECTED).groupBy("reject_reason").count().collect()}
    check("rejected rows by reason", dict(sorted(rej.items())), expected["rejected"])
else:
    print("  SKIP rejected rows not found")
if exists(FMT_INFO):
    check("station_information rows", spark.read.parquet(FMT_INFO).count(), 198)
else:
    print("  SKIP fmt/stationfeed/station_information not found")

print("Part 2: fmt -> agg")
if exists(AGG_OCCUPANCY):
    check("hourly occupancy rows (station x date x hour)", spark.read.parquet(AGG_OCCUPANCY).count(), expected["station_hours"])
else:
    print("  SKIP agg/mobility/station_occupancy_hourly not found")
if exists(AGG_PROFILE):
    rows = spark.read.parquet(AGG_PROFILE).orderBy("hour").collect()
    check("24 hours", len(rows), 24)
    if len(rows) == 24:
        diff = max(abs(r["empty_share"] - e) for r, e in zip(rows, expected["rhythm_empty_share_by_hour"]))
        check("empty_share by hour (tolerance 0.001)", diff < 0.001, True)
else:
    print("  SKIP agg/mobility/network_hourly_profile not found")

print("Part 3: empty-station events")
if exists(AGG_EVENTS):
    ev = {r["event"]: r["count"] for r in spark.read.parquet(AGG_EVENTS).groupBy("event").count().collect()}
    check("events by type", dict(sorted(ev.items())), expected["events"])
else:
    print("  SKIP agg/mobility/station_empty_events not found")

if failures:
    print(f"\n{failures} check(s) failed: re-read the step, compare with the hint, ask for help.")
elif checked == 0:
    print("\nNothing to check yet: run a part first (python part1_raw_to_fmt.py).")
else:
    print(f"\nAll {checked} checks passed so far. SKIP lines = parts not written yet (or your script stopped before its write).")
