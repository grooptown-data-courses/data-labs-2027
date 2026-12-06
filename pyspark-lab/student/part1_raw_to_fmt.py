"""Part 1 - raw -> fmt: read, flatten, type, deduplicate, validate, write Parquet.
Fill the TODO blocks (replace `None`). Run:  python part1_raw_to_fmt.py   then   python check_results.py"""
from pyspark.sql import functions as F

from common import (FMT_INFO, FMT_REJECTED, FMT_STATUS, INFO_SCHEMA, RAW_INFO, RAW_STATUS, STATUS_SCHEMA, get_spark)

spark = get_spark("part1-raw-to-fmt")

# %% 1.1 Why we give a schema: let Spark infer it from ALL the files, and look at the time it takes and the result
inferred = spark.read.option("recursiveFileLookup", "true").json(RAW_STATUS)
inferred.printSchema()
# Q. What is the extra column at the top? Which fields exist twice? Why is inference a bad idea in production?

# %% 1.2 Read with the explicit schema (STATUS_SCHEMA, defined in common.py)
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
print("files read:", n_files, "| unreadable files:", corrupt.count())
corrupt.select("source_file").show(truncate=False)
# Experiment: add .option("mode", "FAILFAST") to the read above and run again. What happens? Why is PERMISSIVE the default
# for a data lake? (then remove it)

# %% 1.3 Flatten: one row per (poll, station). Keep only the snake_case fields, give them clean names and types.
good = raw.filter(F.col("_corrupt_record").isNull())
status = good.select(
    F.timestamp_seconds("lastUpdatedOther").alias("polled_at"),
    F.explode("data.stations").alias("s"),
).select(
    "polled_at",
    F.col("s.station_id").alias("station_id"),
    F.col("s.stationCode").alias("station_code"),
    None,   # TODO bikes        <- s.num_bikes_available
    # num_bikes_available_types = [{"mechanical": 6}, {"ebike": 5}]: this adds up the "ebike" entries (given)
    F.aggregate("s.num_bikes_available_types", F.lit(0), lambda acc, x: acc + F.coalesce(x["ebike"], F.lit(0))).alias("ebikes"),
    None,   # TODO docks        <- s.num_docks_available
    None,   # TODO is_installed <- boolean: s.is_installed == 1   (same for is_renting, is_returning)
    None,   # TODO is_renting
    None,   # TODO is_returning
    None,   # TODO last_reported_at <- epoch seconds to timestamp (like polled_at)
)
before = status.count()     # computed here so that re-running the 1.4 cell alone still prints the right number
print("rows after flatten:", before)

# %% 1.4 Deduplicate: a poll can be delivered twice (retry). A poll of a station is identified by ...?
status = None       # TODO: dropDuplicates on the right columns
print("duplicates removed:", before - status.count())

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
reason = None       # TODO: F.when(...).when(...).when(...)  (no .otherwise: valid rows stay null)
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
swapped = None      # TODO: the same chain as `reason`, with the first two rules swapped (negative_value first)
# toy.withColumn("reject_reason", swapped).show()        # uncomment when `swapped` is written
# Q. Which row changes reason? Imagine the 1 116 rows of the 2 unknown stations also had negative values: what would
#    the count per reason tell the team that owns the reference data? Which rule must come first, and why?

# %% 1.7 Write fmt as Parquet, partitioned by day. Layout: fmt/stationfeed/station_status/date=2026-11-16/part-....parquet
# TODO: add a `date` column (to_date of polled_at), then write valid rows partitioned by date, mode overwrite.
#       Tip: repartition("date") before writing gives one file per day instead of many small ones.
rejected.repartition(1).write.mode("overwrite").parquet(FMT_REJECTED)

fmt = spark.read.parquet(FMT_STATUS)
print("fmt rows:", fmt.count())
fmt.groupBy("date").agg(F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).orderBy("date").show()
# Q. Look at the folder data/fmt/stationfeed/station_status in your file explorer: what do you see? Compare the size of
#    data/raw (JSON) and data/fmt (Parquet).
