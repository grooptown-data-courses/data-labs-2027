"""Compare the Parquet files YOU wrote with the expected values:  python check_results.py
Run it after each part: parts you have not done yet show SKIP, which is fine."""
import json
from pathlib import Path

from pyspark.sql import functions as F

from common import AGG_EVENTS, AGG_OCCUPANCY, FMT_REJECTED, FMT_STATUS, get_spark

expected = json.loads((Path(__file__).resolve().parent / "checkpoints.json").read_text(encoding="utf-8"))
spark = get_spark("check-results")
spark.sparkContext.setLogLevel("ERROR")
failures = 0


def check(label, actual, wanted):
    global failures
    good = actual == wanted
    failures += not good
    print(("  OK   " if good else "  FAIL ") + label + ("" if good else f"   you have {actual}, expected {wanted}"))


def has_data(path):
    return Path(path).exists() and any(Path(path).rglob("*.parquet"))


print("Part 1: Kafka -> fmt")
if has_data(FMT_STATUS):
    fmt = spark.read.parquet(FMT_STATUS)
    n = fmt.count()
    check("fmt rows", n, expected["fmt_rows"])
    no_date = fmt.filter(F.col("date").isNull()).count()
    if no_date:   # messages without polled_at: the topic holds more than the replay (own exercise 1, a typed test message)
        check("rows without polled_at  [your topic holds messages that are not replay polls: ask the teacher to "
              "recreate velib-stations and replay it, then python reset.py]", no_date, 0)
    per_date = {r["date"].isoformat(): {"polls": r["polls"], "rows": r["rows"]}
                for r in fmt.filter(F.col("date").isNotNull()).groupBy("date")
                .agg(F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).collect()}
    check("polls and rows per date", dict(sorted(per_date.items())), expected["fmt_per_date"])
    check("no duplicate (station, poll)  [if it fails: did you delete a checkpoint and run again?]",
          n - fmt.dropDuplicates(["station_id", "polled_at"]).count(), 0)
else:
    print("  SKIP fmt/stationfeed/station_status has no data yet")
if has_data(FMT_REJECTED):
    rej = {r["reject_reason"]: r["count"] for r in spark.read.parquet(FMT_REJECTED).groupBy("reject_reason").count().collect()}
    check("rejected rows by reason", dict(sorted(rej.items())), expected["rejected"])
else:
    print("  SKIP rejected rows not found (step 1.6 is optional)")

print("Part 2: windows")
if has_data(AGG_OCCUPANCY):
    occ = spark.read.parquet(AGG_OCCUPANCY)
    check("station-hours written (the last hour is still open)", occ.count(), expected["station_hours_written"])
    check("polls in the written windows", occ.agg(F.sum("polls")).first()[0], expected["polls_in_written_windows"])
    # date_format uses the Spark session time zone (Europe/Paris); str() of a collected timestamp would use the
    # time zone of the computer and FAIL on a machine set to UTC (Docker, Linux VM).
    check("last hour written", occ.agg(F.date_format(F.max("hour_start"), "yyyy-MM-dd HH:mm:ss")).first()[0],
          expected["last_hour_written"])
else:
    print("  SKIP agg/mobility/station_occupancy_hourly has no data yet")
print("  (the hourly rhythm of 2.4 lives in memory: compare its 'empty_share' with Day 1; the busiest hour is the 9 h one)")

print("Part 3: empty-station events with state")
if has_data(AGG_EVENTS):
    ev = {r["event"]: r["count"] for r in spark.read.parquet(AGG_EVENTS).groupBy("event").count().collect()}
    check("events by type", dict(sorted(ev.items())), expected["events"])
else:
    print("  SKIP agg/mobility/station_empty_events has no data yet")

print("\nAll checks passed." if not failures else f"\n{failures} check(s) failed: re-read the step, compare with the hint, ask for help.")
