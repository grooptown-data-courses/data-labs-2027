"""Part 2 - fmt -> agg with event-time WINDOWS, a WATERMARK and OUTPUT MODES (the stream twin of Day 1, Part 2).
Needs Part 1 done (or the teacher's fmt). Fill the TODO blocks. Run:  python part2_windows.py   then   python check_results.py"""
from pyspark.sql import functions as F

from common import AGG_OCCUPANCY, FMT_STATUS, checkpoint, get_spark, load_station_info, watch

spark = get_spark("part2-windows")

# %% 2.1 Read the fmt layer AS A STREAM (given): every new Parquet file that appears in the folder is new input.
schema = spark.read.parquet(FMT_STATUS).schema    # a file stream needs its schema upfront
status = (
    spark.readStream.schema(schema)
    .option("maxFilesPerTrigger", 3)              # 3 files per micro-batch, to watch the stream advance
    .parquet(FMT_STATUS)
    .filter("is_renting")                         # closed stations are not an "empty station problem" (as on Day 1)
)
info = load_station_info(spark).select("station_id", "capacity")
enriched = (
    status.join(F.broadcast(info), "station_id")
    .withColumn("fill_rate", F.col("bikes") / F.col("capacity"))
    .withColumn("is_empty", (F.col("bikes") == 0).cast("int"))
)

# %% 2.2 One row per station and per HOUR of event time. F.window("polled_at", "1 hour") builds the hourly buckets;
#      the watermark says "I accept polls up to 10 minutes late; after that I close the hour and forget it".
#      Columns wanted: station_id, hour_start (= window start), polls, avg_fill_rate (rounded to 3), min_bikes, empty_polls.
occupancy = None    # TODO: enriched.withWatermark(...).groupBy("station_id", F.window(...).alias("w")).agg(...).select(...)

# %% 2.3 Write with output mode "append": a window is written ONCE, when the watermark proves that it is closed.
q = (
    occupancy.writeStream.queryName("occupancy")
    .format("parquet").outputMode("append")
    .option("path", AGG_OCCUPANCY)
    .option("checkpointLocation", checkpoint("part2_occupancy"))
    .trigger(availableNow=True)
    .start()
)
watch(q, "occupancy")
out = spark.read.parquet(AGG_OCCUPANCY)
last = out.agg(F.date_format(F.max("hour_start"), "yyyy-MM-dd HH:mm:ss")).first()[0]   # Paris time (session time zone)
print("station-hours written:", out.count(), "| last hour written:", last)
# Q1. Day 1 gave 9 384 station-hours. Why does the stream write fewer? Which hour is missing, and why does it never come
#     out of this query (even though all the data has been read)? What would make it come out?

# %% 2.4 The daily rhythm, with output mode "complete": the WHOLE result table is rewritten at every micro-batch.
#      No window here (24 keys: the hour of the day), so no watermark and nothing to close. Re-read the status stream
#      (copy the reading of 2.1) and compute per hour of the day: empty_share (rounded to 4) and polls.
#      The "memory" sink keeps the table in memory under the query name: query it with SQL.
rhythm = None   # TODO: the stream of 2.1 -> groupBy(F.hour("polled_at").alias("hour")).agg(...)
q2 = (
    rhythm.writeStream.queryName("rhythm")
    .format("memory").outputMode("complete")
    .option("checkpointLocation", checkpoint("part2_rhythm"))
    .trigger(availableNow=True)
    .start()
)
watch(q2, "rhythm")
spark.sql("SELECT * FROM rhythm ORDER BY hour").show(24)
# Q2. Compare the busiest hour with Day 1 (Part 2.4). Same data, same answer? Why is `complete` fine here but would not be
#     fine for a table with one row per station and per hour, on a stream that never stops?
