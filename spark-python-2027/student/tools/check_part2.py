"""Self-check of Part 2: reads what your job wrote in usage/velibAnalysis/ and compares it with the reference numbers.

    python tools/check_part2.py            (from the student/ folder, venv activated, after the job ran for both days)
Ends with "Part 2 (job output): x / y checks right · w wrong, u not reached" and, on a new line,
"Part 2 (job output): z% right · ✓ done" or "✗ not done yet: …" (z = right checks only). tools/check.py runs it too, with Q1-Q16.
env: LAKE (default data/datalake)
"""
import os
import sys
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from java_check import need_java  # noqa: E402  (Spark 4 needs Java 17+: see tools/java_check.py)
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

HERE = Path(__file__).resolve().parent.parent
USAGE = Path(os.environ.get("LAKE", HERE / "data" / "datalake")).resolve() / "usage" / "velibAnalysis"

# day -> (StationsMostOftenEmpty: sum(empty_polls), first station, its empty_pct;
#         OccupancyByHour: sum(polls), max(empty_pct);  StationDailyReport: rows, sum(polls), unknown stations)
REF = {
    "20261116": (637, 653140345, 29.6, 287, 13.5, 199, 57101, 2),
    "20261117": (624, 20636368032, 39.5, 271, 8.2, 196, 53111, 2),
}
failures = 0
total = 0
unreached = 0
RESULT = (0, 0, 0, 0)  # (right, total, wrong, not done yet), set by main(); read by tools/check.py
FULL = 16          # checks per day when the three tables exist (a missing table skips its sub-checks)


def check(label, cond, hint, exists=False):
    """exists=True: the check that a table was written; when it fails the table is 'not done yet', not 'wrong'."""
    global failures, total, unreached
    total += 1
    try:
        ok = bool(cond())
    except Exception:  # a missing column, an empty table...: the check fails, the hint says why
        ok = False
    if exists and not ok:
        unreached += 1
    else:
        failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} {label:<62} {'' if ok else '-> ' + hint}")


def verdict_line(label, right, total, wrong=0, empty=0, next_step="go on"):
    """Second progress line (lab rule, Thibaut 2026-12-12): % of RIGHT checks only (wrong and not done/not reached
    are not right); ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    todo = []
    if wrong:
        todo.append(f"fix the {wrong} wrong check{'s' if wrong > 1 else ''} above "
                    f"(hint printed next to {'it' if wrong == 1 else 'each'})")
    if empty:
        todo.append(f"do the {empty} check{'s' if empty > 1 else ''} not done yet")
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(todo)


def files(path: Path):
    return [p.name for p in path.glob("part-*.parquet")] if path.is_dir() else []


def main() -> int:
    need_java()
    spark = (SparkSession.builder.master("local[2]").appName("check_part2")
             .config("spark.ui.enabled", "false").config("spark.log.level", "ERROR")
             .config("spark.sql.session.timeZone", "Europe/Paris").getOrCreate())
    for day, (sum_empty, first_id, first_pct, sum_polls, max_empty, n_stations, sum_st_polls, unknown) in REF.items():
        print(f"===== {day}")
        p1 = USAGE / "StationsMostOftenEmpty" / day
        check(f"StationsMostOftenEmpty/{day} exists, one Parquet file", lambda: len(files(p1)) == 1,
              "run the job for this day; one file = coalesce(1) in write() (BLANK 5)", exists=True)
        if files(p1):
            df = spark.read.parquet(str(p1))
            check("  columns station_id, polls, empty_polls, empty_pct",
                  lambda: df.columns == ["station_id", "polls", "empty_polls", "empty_pct"],
                  f"found {', '.join(df.columns)} (BLANK 2: names and order of the SELECT)")
            check("  10 rows", lambda: df.count() == 10, f"found {df.count()}: LIMIT 10 (BLANK 2)")
            check("  sum of empty_polls", lambda: df.agg(F.sum("empty_polls")).first()[0] == sum_empty,
                  "is_renting = 1? FROM station_poll (deduplicated), not station_status? (BLANK 2)")
            first = df.first()
            check(f"  first row = {first_id} with {first_pct}%",
                  lambda: first[0] == first_id and first[3] == first_pct,
                  f"found {first[0]} / {first[3]}: ORDER BY empty_pct DESC, station_id; ROUND(..., 1)")
        p2 = USAGE / "OccupancyByHour" / day
        check(f"OccupancyByHour/{day} exists, one Parquet file", lambda: len(files(p2)) == 1,
              "run the job; coalesce(1) (BLANK 5)", exists=True)
        if files(p2):
            df = spark.read.parquet(str(p2))
            check("  columns hour, polls, occupancy_pct, empty_pct",
                  lambda: df.columns == ["hour", "polls", "occupancy_pct", "empty_pct"],
                  f"found {', '.join(df.columns)} (BLANK 3)")
            check("  24 rows (hours 0 to 23)", lambda: df.count() == 24,
                  f"found {df.count()}: GROUP BY HOUR(fetched_at) (BLANK 3)")
            check("  sum of polls over the hours", lambda: df.agg(F.sum("polls")).first()[0] == sum_polls,
                  "polls = COUNT(DISTINCT fetched_at), not COUNT(*) (BLANK 3)")
            check(f"  highest empty_pct = {max_empty}", lambda: df.agg(F.max("empty_pct")).first()[0] == max_empty,
                  "empty_pct = ROUND(100 * AVG(CASE WHEN bikes = 0 THEN 1 ELSE 0 END), 1); time zone = Europe/Paris")
            check("  occupancy_pct is never null", lambda: df.filter(F.col("occupancy_pct").isNull()).count() == 0,
                  "AVG ignores NULLs: did you divide by NULLIF(bikes + docks, 0)?")
        p3 = USAGE / "StationDailyReport" / day
        check(f"StationDailyReport/{day} exists, one Parquet file", lambda: len(files(p3)) == 1,
              "run the job; coalesce(1) (BLANK 5)", exists=True)
        if files(p3):
            df = spark.read.parquet(str(p3))
            check(f"  {n_stations} stations (open ones)", lambda: df.count() == n_stations,
                  f"found {df.count()}: an INNER join drops the unknown stations, use a LEFT join (BLANK 4)")
            check(f"  {unknown} stations unknown to the reference file (name null)",
                  lambda: df.filter(~F.col("known_station")).count() == unknown,
                  'known_station = F.col("name").isNotNull() (BLANK 4)')
            check("  sum of polls", lambda: df.agg(F.sum("polls")).first()[0] == sum_st_polls,
                  "join on station_id only (BLANK 4)")
            check(f"  day column = {day[:4]}-{day[4:6]}-{day[6:]} (type date)",
                  lambda: df.schema["day"].dataType.typeName() == "date"
                  and df.select("day").distinct().count() == 1,
                  'F.to_date(F.lit(day), "yyyyMMdd") (BLANK 4)')
    spark.stop()
    global unreached, RESULT
    skipped = max(FULL * len(REF) - total, 0)        # sub-checks of a missing table: not reached, not right
    unreached += skipped
    done = total - failures - (unreached - skipped)
    n = total + skipped
    RESULT = (done, n, failures, unreached)
    pct = 100 * done // n if n else 0
    bar = "█" * (30 * pct // 100) + "░" * (30 - 30 * pct // 100)
    print(f"\nPart 2 (job output): {done} / {n} checks right · {failures} wrong, {unreached} not done yet {bar}")
    print(verdict_line("Part 2 (job output)", done, n, failures, unreached,
                       "your usage layer is ready to be indexed into Elasticsearch (the ELK step of your project)"))
    if failures or unreached:
        print("Read the hints above, fix, rerun the job for the day, check again.")
    return 0 if failures == 0 and unreached == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
