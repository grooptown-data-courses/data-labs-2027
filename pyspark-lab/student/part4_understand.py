"""Part 4 - What did Spark just do? (no code to write: run, look at the plans and at the Spark UI, answer Q4.1-Q4.6)
Run:  python part4_understand.py      Answers: my_answers.py, then  python check_results.py 4"""
import time

from pyspark.sql import functions as F

from common import FMT_INFO, FMT_STATUS, RAW_STATUS, STATUS_SCHEMA, get_spark, need, wait_for_enter

need(FMT_STATUS, "Part 1 (step 1.7)", 4)
spark = get_spark("part4-understand")
status = spark.read.parquet(FMT_STATUS)
info = spark.read.parquet(FMT_INFO).select("station_id", "name", "capacity")

# %% The plan of the "top empty stations" query
top = (status.filter("is_renting").join(F.broadcast(info), "station_id")
       .groupBy("station_id", "name").agg(F.avg((F.col("bikes") == 0).cast("int")).alias("empty_share"))
       .orderBy(F.desc("empty_share")).limit(10))
top.explain()
# Q4.1 Find the lines: scan of the Parquet files, the broadcast join, the Exchange (= a SHUFFLE). Which operations cause the Exchange?
# Q4.2 What does PushedFilters mean?
# Q4.3 Add .filter("date = '2026-11-16'") before the join and explain() again: what changes (look at PartitionFilters)?

# %% Partitions and tasks
print("partitions of the Parquet read:", status.rdd.getNumPartitions())
print("shuffle partitions setting   :", spark.conf.get("spark.sql.shuffle.partitions"))
# Q4.4 Run top.collect() then open http://localhost:4040 -> Jobs -> your job -> Stages. How many stages? How many tasks
#      in the stage that reads the Parquet files (the number for my_answers.py), and why?
t0 = time.time(); top.collect(); print(f"1st run (no cache, includes warm-up): {time.time() - t0:.2f}s")
t0 = time.time(); top.collect(); print(f"2nd run (no cache, warm): {time.time() - t0:.2f}s")
# The 1st run pays one-off costs (JVM warm-up, code generation, reading the Parquet footers): compare the cache with the
# 2nd run, never with the 1st one, otherwise you measure the warm-up and not the cache. Also look at the 2nd run in the
# Jobs tab: one stage is "skipped" (Spark reuses the shuffle files written by the 1st run of the same DataFrame).

# %% Cache
status.cache()
status.count()                   # first action fills the cache
t0 = time.time(); top.collect(); print(f"with cache: {time.time() - t0:.2f}s")
# Q4.5 Storage tab of the Spark UI: how big is the cached data? Compare "with cache" with the 2nd run (not the 1st):
#     is it faster, by how much? Is it always worth caching?
status.unpersist()

# %% ★ Optional: a case where the cache DOES pay. Several actions reuse one DataFrame that is costly to rebuild:
# every action re-reads and re-parses ALL the raw JSON files, explodes them, deduplicates (a shuffle) and joins them
# with the station list: Part 1 in a nutshell, redone for every question.
polls = (spark.read.schema(STATUS_SCHEMA).option("recursiveFileLookup", "true").json(RAW_STATUS)
         .select(F.timestamp_seconds("lastUpdatedOther").alias("ts"), F.explode("data.stations").alias("s"))
         .select("ts", "s.station_id", F.col("s.num_bikes_available").alias("bikes"))
         .dropDuplicates(["station_id", "ts"])
         .join(info, "station_id"))


def three_questions(df):
    """Three actions on the same DataFrame, as a notebook user would ask them one after the other."""
    t0 = time.time()
    df.filter("bikes = 0").count()                                                      # how many empty polls?
    df.groupBy(F.hour("ts").alias("hour")).agg(F.avg("bikes")).collect()               # bikes per hour
    (df.groupBy("name").agg(F.avg(F.col("bikes") / F.col("capacity")).alias("fill"))   # 5 emptiest stations
       .orderBy("fill").limit(5).collect())
    return time.time() - t0


print(f"3 questions, no cache, 1st round (warm-up): {three_questions(polls):.2f}s")
print(f"3 questions, no cache, 2nd round          : {three_questions(polls):.2f}s")
polls.cache(); polls.count()     # fill the cache once
print(f"3 questions, cached, 1st round            : {three_questions(polls):.2f}s")
print(f"3 questions, cached, 2nd round            : {three_questions(polls):.2f}s")
# Q4.6 ★ Why does the cache pay here and not in Q4? (What does each action redo without the cache? Look at the
#      Jobs tab: how many jobs scan the JSON files in each round?) What would you lose if `polls` did not fit in memory?
wait_for_enter("Explore the Spark UI (Jobs, Stages, SQL, Storage), then press Enter to stop Spark...")
