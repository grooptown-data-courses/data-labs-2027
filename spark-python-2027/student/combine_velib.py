"""ISEP S13 Spark lab, Part 2: the project's Spark step (STARTER: fill the 5 blanks marked BLANK).
formatted layer (written by pandas in Episode VII of the Airflow TP) -> usage layer (Parquet), for one day.

  run:    python tools/run_job.py 20261116          (= spark-submit --master local[4] combine_velib.py data/datalake 20261116)
  check:  python tools/check_part2.py

Each blank is a `raise NotImplementedError("BLANK n ...")`: the job runs up to the first blank you have not filled,
and the error message tells you which blank to fill next. Replace the whole `raise` line with your code.
"""
import re
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent / "tools"))
from java_check import need_java  # noqa: E402  (Spark 4 needs Java 17+; no-op under spark-submit)


def write(df: DataFrame, path: str) -> None:
    """BLANK 5: write df as Parquet into path, as ONE file, and so that running the job twice for the same day
    replaces the folder instead of failing (Airflow retries a failed task!)."""
    raise NotImplementedError("BLANK 5: write(df, path)")


def main(argv: list[str]) -> int:
    if len(argv) != 2 or not re.fullmatch(r"\d{8}", argv[1]):
        print("usage: combine_velib.py <datalake-root> <yyyymmdd>   e.g. combine_velib.py data/datalake 20261116",
              file=sys.stderr)
        return 2
    lake, day = argv[0].rstrip("/"), argv[1]
    status_path = f"{lake}/formatted/velib/StationStatus/{day}"
    information_path = f"{lake}/formatted/velib/StationInformation/{day}"
    usage_path = f"{lake}/usage/velibAnalysis"

    # No .master(...) here: the master is chosen by spark-submit (--master local[4] on a laptop, a cluster URL later).
    need_java()
    spark = (SparkSession.builder
             .appName(f"CombineVelib-{day}")
             .config("spark.sql.session.timeZone", "Europe/Paris")  # Paris stations: hours shown in Paris time
             .getOrCreate())

    # ---- 1. Read the formatted layer and give the two entities a SQL name -------------------------------------
    # BLANK 1: read status_path and information_path (Parquet) and register them as the temp views
    #          "station_status" and "station_information" (Part 1.3 showed you how).
    raise NotImplementedError("BLANK 1: read the formatted layer and register the two temp views")

    # ---- 2. One row per station and per poll (a retried call stores the same poll twice), no impossible counts --
    spark.sql("""
      CREATE OR REPLACE TEMP VIEW station_poll AS
      SELECT DISTINCT station_id, fetched_at, num_bikes_available, num_docks_available, is_renting
      FROM station_status
      WHERE num_bikes_available >= 0 AND num_docks_available >= 0""")

    # ---- 3. Usage 1: the 10 stations most often empty (closed stations not counted) ---------------------------
    # BLANK 2: your query of Part 1.3, on station_poll, with LIMIT 10. Columns: station_id, polls, empty_polls, empty_pct
    raise NotImplementedError("BLANK 2: most_often_empty = spark.sql(...)")

    # ---- 4. Usage 2: hour by hour, how full is the network and how many stations are empty --------------------
    # BLANK 3: one row per hour of the day (0-23), ordered by hour, open stations only (is_renting = 1). Columns:
    #   hour          = HOUR(fetched_at)
    #   polls         = number of distinct polls in that hour
    #   occupancy_pct = ROUND(100 * AVG(bikes / (bikes + docks)), 1)   careful: bikes + docks can be 0 -> NULLIF
    #   empty_pct     = ROUND(100 * share of the rows with no bike, 1)
    raise NotImplementedError("BLANK 3: occupancy_by_hour = spark.sql(...)")

    # ---- 5. Usage 3 (the JOIN of the project grid): one row per station of the day, with its name and capacity --
    per_station = (spark.table("station_poll")
                   .filter(F.col("is_renting") == 1)
                   .groupBy("station_id")
                   .agg(F.count(F.lit(1)).alias("polls"),
                        F.round(F.avg(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)) * 100, 1)
                         .alias("empty_pct"),
                        F.round(F.avg(F.when(F.col("num_docks_available") == 0, 1).otherwise(0)) * 100, 1)
                         .alias("full_pct"),
                        F.round(F.avg("num_bikes_available"), 1).alias("avg_bikes")))
    stations = spark.table("station_information").select("station_id", "name", "capacity")
    # BLANK 4: join per_station with stations on station_id so that a station missing from the reference file is
    #          KEPT (with name = null), and broadcast the small table (Part 1.5). Then add the columns
    #          known_station (= name is not null) and day (= the date of `day`: F.to_date(F.lit(day), "yyyyMMdd")).
    raise NotImplementedError("BLANK 4: joined = per_station.join(...)...")
    station_daily_report = (joined
                            .select("day", "station_id", "name", "capacity", "known_station", "polls",
                                    "empty_pct", "full_pct", "avg_bikes")
                            .orderBy(F.col("empty_pct").desc(), F.col("station_id")))

    # ---- 6. Write the usage layer: <layer>/<group>/<entity>/<day>/ ---------------------------------------------
    write(most_often_empty, f"{usage_path}/StationsMostOftenEmpty/{day}")
    write(occupancy_by_hour, f"{usage_path}/OccupancyByHour/{day}")
    write(station_daily_report, f"{usage_path}/StationDailyReport/{day}")

    # ---- 7. A short log for the Airflow task (read back what was written) -------------------------------------
    most_often_empty.show()
    occupancy_by_hour.show(24)
    report = spark.read.parquet(f"{usage_path}/StationDailyReport/{day}")
    unknown = report.filter(~F.col("known_station")).count()
    print(f"StationDailyReport {day}: {report.count()} stations, {unknown} unknown to the reference file")
    report.show(5, truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
