"""Part 1 - raw -> fmt: read, flatten, type, deduplicate, validate, write Parquet.
Fill the TODO blocks (replace `None`). Run:  python part1_raw_to_fmt.py   then   python check_results.py 1
Questions Q1.1-Q1.11: answer them in my_answers.py. A step still `None` stops the script with a message (no crash)."""
from pathlib import Path

from pyspark.sql import functions as F

from common import (FMT_INFO, FMT_REJECTED, FMT_STATUS, INFO_SCHEMA, RAW_INFO, RAW_STATUS, STATUS_SCHEMA, get_spark,
                    record, todo)

spark = get_spark("part1-raw-to-fmt")

# %% 1.1 Why we give a schema: let Spark infer it from ALL the files, and look at the time it takes and the result
inferred = spark.read.option("recursiveFileLookup", "true").json(RAW_STATUS)
inferred.printSchema()
# Q1.1 What is the extra column at the top?  Q1.2 How many counters exist twice?  Q1.3 Why not infer in production?

# %% 1.2 Read with the explicit schema (STATUS_SCHEMA, defined in common.py). Read the LAB.md box "Read modes" first:
#     PERMISSIVE (the default) puts every file it cannot parse into the column _corrupt_record of STATUS_SCHEMA.
raw = (
    spark.read.schema(STATUS_SCHEMA)
    .option("recursiveFileLookup", "true")      # the folder holds one sub-folder per day
    .json(RAW_STATUS)
    .withColumn("source_file", F.col("_metadata.file_path"))
    .cache()
)
# TODO: how many files were read? how many could not be parsed (column _corrupt_record is not null)? which ones?
n_files = None      # hint: raw.select("source_file")... distinct, count
corrupt = None      # hint: a filter on _corrupt_record
todo("1.2", n_files, corrupt)
print("files read:", n_files, "| unreadable files:", corrupt.count())
record("1.2", [n_files, corrupt.count()])
corrupt.select("source_file").show(truncate=False)
# Experiment: add .option("mode", "FAILFAST") to the read above and run again (then remove it).
# Q1.4 What happens?  Q1.5 Why is PERMISSIVE the default, and the right mode for a data lake?

# %% 1.3 Flatten: one row per (poll, station). Keep only the snake_case fields, give them clean names and types.
good = raw.filter(F.col("_corrupt_record").isNull())
# Every new column needs a name: .alias("bikes"). One TODO per line; polled_at, station_id, station_code, ebikes are given.
bikes = None             # TODO 1.3  bikes            <- s.num_bikes_available
docks = None             # TODO 1.3  docks            <- s.num_docks_available
is_installed = None      # TODO 1.3  is_installed     <- boolean: s.is_installed == 1
is_renting = None        # TODO 1.3  is_renting       <- same with s.is_renting
is_returning = None      # TODO 1.3  is_returning     <- same with s.is_returning
last_reported_at = None  # TODO 1.3  last_reported_at <- epoch seconds to timestamp (like polled_at)
todo("1.3", bikes, docks, is_installed, is_renting, is_returning, last_reported_at)
status = good.select(
    F.timestamp_seconds("lastUpdatedOther").alias("polled_at"),
    F.explode("data.stations").alias("s"),
).select(
    "polled_at",
    F.col("s.station_id").alias("station_id"),
    F.col("s.stationCode").alias("station_code"),
    bikes,
    # num_bikes_available_types = [{"mechanical": 6}, {"ebike": 5}]: this adds up the "ebike" entries (given)
    F.aggregate("s.num_bikes_available_types", F.lit(0), lambda acc, x: acc + F.coalesce(x["ebike"], F.lit(0))).alias("ebikes"),
    docks, is_installed, is_renting, is_returning, last_reported_at,
)
before = status.count()     # computed here so that re-running the 1.4 cell alone still prints the right number
print("rows after flatten:", before)
record("1.3", before)

# %% 1.4 Deduplicate: a poll can be delivered twice (retry). A poll of a station is identified by ...?
status = None       # TODO 1.4: dropDuplicates on the right columns
todo("1.4", status)
print("duplicates removed:", before - status.count())
record("1.4", before - status.count())

# %% 1.5 Station reference data (small, static): flatten it and write it to fmt
info = (
    spark.read.schema(INFO_SCHEMA).option("recursiveFileLookup", "true").json(RAW_INFO)
    .select(F.explode("data.stations").alias("s")).select("s.*")
    .withColumnRenamed("stationCode", "station_code")
)
info.write.mode("overwrite").parquet(FMT_INFO)
info = spark.read.parquet(FMT_INFO)

# %% 1.6 Validate against the reference data. Rejected rows are KEPT, with the reason, never silently dropped.
#   unknown_station : the station is not in the reference data (no capacity)
#   negative_value  : bikes < 0 or docks < 0
#   over_capacity   : more bikes than the station capacity
# The order of the rules matters (a row gets ONE reason): follow the order above. You will see why in 1.6b.
# LAB.md box "One reason per row": a LEFT join keeps the unknown stations, with capacity = null.
reason = None       # TODO 1.6: F.when(...).when(...).when(...)  (no .otherwise: valid rows stay null)
todo("1.6", reason)
checked = (
    status.join(F.broadcast(info.select("station_id", "capacity")), "station_id", "left")
    .withColumn("reject_reason", reason)
    .cache()
)
rejected = checked.filter(F.col("reject_reason").isNotNull())
valid = checked.filter(F.col("reject_reason").isNull()).drop("capacity", "reject_reason")
rejected.groupBy("reject_reason").count().orderBy("reject_reason").show()

# %% 1.6b Why the order matters. No row of this dataset breaks two rules, so test your rules on 3 hand-made rows.
toy = spark.createDataFrame(
    [(1, -1, 3, None),      # unknown station AND negative bikes
     (2, -1, 3, 20),        # negative bikes only
     (3, 50, 0, 20)],       # over capacity only
    "station_id long, bikes int, docks int, capacity int")
toy.withColumn("reject_reason", reason).show()
swapped = None      # TODO 1.6b: the same chain as `reason`, with the first two rules swapped (negative_value first)
if swapped is None:
    print(">>> TODO 1.6b: write `swapped` (steps 1.7 still run below)")
else:
    toy_swapped = toy.withColumn("reject_reason", swapped)
    toy_swapped.show()
    record("1.6b", [r["reject_reason"] for r in toy_swapped.orderBy("station_id").collect()])
# Q1.6 Which row changes reason? Imagine the 1 116 rows of the 2 unknown stations also had negative values: what would
#      the count per reason tell the team that owns the reference data?  Q1.7 Which rule must come first, and why?
# Q1.8 Why do we KEEP the rejected rows instead of dropping them?  Q1.9 Why is raw never modified?

# %% 1.7 Write fmt as Parquet, partitioned by day. Layout: fmt/stationfeed/station_status/date=2026-11-16/part-....parquet
# TODO 1.7: add a `date` column (to_date of polled_at), then write valid rows partitioned by date, mode overwrite.
#       Tip: repartition("date") before writing gives one file per day instead of many small ones.
#       Skeleton (LAB.md Step 1.7), replace each ___ and remove the leading '# ':
# (valid.withColumn("date", F.to_date(___))
#       .repartition("date")
#       .write.mode(___).partitionBy(___).parquet(FMT_STATUS))

rejected.repartition(1).write.mode("overwrite").parquet(FMT_REJECTED)

todo("1.7", True if Path(FMT_STATUS).exists() else None)     # the folder appears when your write runs
fmt = spark.read.parquet(FMT_STATUS)
print("fmt rows:", fmt.count())
fmt.groupBy("date").agg(F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).orderBy("date").show()
# Q1.10 Look at the folder data/fmt/stationfeed/station_status in your file explorer: how many date=... folders?
# Q1.11 Compare the size of data/raw (JSON) and data/fmt (Parquet): which is smaller?
