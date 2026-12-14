"""Part 2 - fmt -> agg with event-time WINDOWS, a WATERMARK and OUTPUT MODES (the stream twin of Day 1, Part 2).
Needs the fmt table of Part 1 (not done? this script offers python catchup.py 2). Fill the TODO blocks (LAB.md, Part 2).
Run:  python part2_windows.py   then   python check_results.py 2
Changed your code? python reset.py part2 first."""
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from common import AGG_OCCUPANCY, FMT_STATUS, checkpoint, get_spark, load_station_info, need_fmt, record, todo, watch

need_fmt()                                        # Part 1 not done yet: explains and offers the catch-up (asks first)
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
occupancy = todo("2.2", occupancy)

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
if any(Path(AGG_OCCUPANCY).rglob("*.parquet")):
    out = spark.read.parquet(AGG_OCCUPANCY)
    last = out.agg(F.date_format(F.max("hour_start"), "yyyy-MM-dd HH:mm:ss")).first()[0]   # Paris time (session time zone)
    print("station-hours written:", out.count(), "| last hour written:", last)
else:
    print("station-hours written: 0  (no window was ever closed: is there a watermark BEFORE the groupBy?)")
# Q2.1 Day 1 gave 9 384 station-hours. Which hour of 2026-11-17 is missing here (HH:MM)?
# Q2.2 Why does that hour never come out of this query, although all the data has been read? What would make it come out?
# Q2.3 Without the withWatermark(...) line, what does Spark do with this append query?

# %% 2.4 The daily rhythm, with output mode "complete": the WHOLE result table is rewritten at every micro-batch.
#      No window here (24 keys: the hour of the day), so no watermark and nothing to close. Re-read the status stream
#      (copy the reading of 2.1) and compute per hour of the day: empty_share (rounded to 4) and polls.
#      The "memory" sink keeps the table in memory under the query name: query it with SQL.
rhythm = None   # TODO: the stream of 2.1 -> groupBy(F.hour("polled_at").alias("hour")).agg(...)
rhythm = todo("2.4", rhythm)
# The memory sink lives only in this Python process: a new run starts with an EMPTY table. A kept checkpoint would
# say "every file is already done", nothing would be re-read and the table would stay empty. So this query starts
# from a fresh checkpoint every run (a memory sink must never keep its checkpoint).
shutil.rmtree(checkpoint("part2_rhythm"), ignore_errors=True)
q2 = (
    rhythm.writeStream.queryName("rhythm")
    .format("memory").outputMode("complete")
    .option("checkpointLocation", checkpoint("part2_rhythm"))
    .trigger(availableNow=True)
    .start()
)
watch(q2, "rhythm")
spark.sql("SELECT * FROM rhythm ORDER BY hour").show(24)
rows = spark.sql("SELECT * FROM rhythm ORDER BY hour").collect()
record("2.4", [{k: r[k] for k in ("hour", "empty_share", "polls") if k in r.asDict()} for r in rows])
# Q2.4 Which hour of the day (0-23) has the highest empty_share? (same as Day 1?)
# Q2.5 Why is `complete` fine here, but not for a table with one row per station and per hour, on a stream that never stops?
# Answer in my_answers.py, then: python check_results.py 2
