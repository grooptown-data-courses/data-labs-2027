"""Part 4 - What did Spark just do? (no code to write: run, look at the plans and at the Spark UI, answer Q4.1-Q4.6)
Run:  python part4_understand.py      Answers: my_answers.py, then  python check_results.py 4"""
import statistics
import time

from pyspark.sql import functions as F

from common import FMT_INFO, FMT_STATUS, RAW_STATUS, STATUS_SCHEMA, get_spark, need, wait_for_enter

need(FMT_STATUS, "Part 1 (step 1.7)", 4)
spark = get_spark("part4-understand")
status = spark.read.parquet(FMT_STATUS)
info = spark.read.parquet(FMT_INFO).select("station_id", "name", "capacity")

# %% The plan of the "top empty stations" query
def top_query():
    """The query as a NEW DataFrame: Spark plans it again at each call (why it matters: see "Cache" below)."""
    return (status.filter("is_renting").join(F.broadcast(info), "station_id")
            .groupBy("station_id", "name").agg(F.avg((F.col("bikes") == 0).cast("int")).alias("empty_share"))
            .orderBy(F.desc("empty_share")).limit(10))


def median_time(label, runs):
    """Build and run the query `runs` times; return the median time in seconds. `label` names the jobs in the Spark UI."""
    times = []
    for i in range(1, runs + 1):
        spark.sparkContext.setJobDescription(f"{label}, run {i}")
        t0 = time.time()
        top_query().collect()
        times.append(time.time() - t0)
    return statistics.median(times)


top_query().explain()
# Q4.1 Find the lines: scan of the Parquet files, the broadcast join, the Exchange (= a SHUFFLE). Which operations cause the Exchange?
# Q4.2 What does PushedFilters mean?
# Q4.3 Add .filter("date = '2026-11-16'") before the join and explain() again: what changes (look at PartitionFilters)?

# %% Partitions and tasks
print("partitions of the Parquet read:", status.rdd.getNumPartitions())
print("shuffle partitions setting   :", spark.conf.get("spark.sql.shuffle.partitions"))
print(f"1st run (no cache, includes warm-up)  : {median_time('1st run', 1):.2f}s")
# Q4.4 Spark UI -> Jobs -> the jobs named "1st run, run 1" -> Stages (the script stops a few lines below: open the UI then).
#      How many stages? How many tasks in the stage that reads the Parquet files (the number for my_answers.py), and why?

# %% Cache
# The 1st run pays one-off costs (JVM warm-up, code generation, reading the Parquet footers), and Java keeps speeding up
# during the next runs. So we never compare with the 1st run, we take the median of 5 runs, and we measure "no cache"
# twice: before AND after the cache.
print(f"no cache, before (median of 5 runs)   : {median_time('no cache, before', 5):.2f}s")
status.cache()
spark.sparkContext.setJobDescription("status.count() fills the cache")
status.count()                   # first action fills the cache
print(f"with cache (median of 5 runs)         : {median_time('with cache', 5):.2f}s")
# top_query() builds the query again AFTER cache(): the plan of a DataFrame is fixed the first time it runs, so a
# DataFrame that already ran before cache() never reads the cache. Proof that these runs do read it: SQL / DataFrame tab,
# a query named "with cache", InMemoryTableScan in the graph.
wait_for_enter("Storage tab of http://localhost:4040: how big is the cached table? (Q4.5), then press Enter to go on...")
status.unpersist()
print(f"no cache, after (median of 5 runs)    : {median_time('no cache, after', 5):.2f}s")
# Q4.5 Compare "with cache" with "no cache, after" (Java is about as warm in both): is the cache faster, by how much? Why is
#      "no cache, before" slower than "no cache, after"? Is it always worth caching?

# %% ★ Optional: a case where the cache DOES pay. Several actions reuse one DataFrame that is costly to rebuild:
# every action re-reads and re-parses ALL the raw JSON files, explodes them, deduplicates (a shuffle) and joins them
# with the station list: Part 1 in a nutshell, redone for every question.
polls = (spark.read.schema(STATUS_SCHEMA).option("recursiveFileLookup", "true").json(RAW_STATUS)
         .select(F.timestamp_seconds("lastUpdatedOther").alias("ts"), F.explode("data.stations").alias("s"))
         .select("ts", "s.station_id", F.col("s.num_bikes_available").alias("bikes"))
         .dropDuplicates(["station_id", "ts"])
         .join(info, "station_id"))


def three_questions(df, label):
    """Three actions on the same DataFrame, as a notebook user would ask them one after the other."""
    spark.sparkContext.setJobDescription(f"3 questions, {label}")
    t0 = time.time()
    df.filter("bikes = 0").count()                                                      # how many empty polls?
    df.groupBy(F.hour("ts").alias("hour")).agg(F.avg("bikes")).collect()               # bikes per hour
    (df.groupBy("name").agg(F.avg(F.col("bikes") / F.col("capacity")).alias("fill"))   # 5 emptiest stations
       .orderBy("fill").limit(5).collect())
    return time.time() - t0


print(f"3 questions, no cache, 1st round (warm-up): {three_questions(polls, 'no cache, 1st round'):.2f}s")
print(f"3 questions, no cache, 2nd round          : {three_questions(polls, 'no cache, 2nd round'):.2f}s")
spark.sparkContext.setJobDescription("polls.count() fills the cache")
polls.cache(); polls.count()     # fill the cache once
print(f"3 questions, cached, 1st round            : {three_questions(polls, 'cached, 1st round'):.2f}s")
print(f"3 questions, cached, 2nd round            : {three_questions(polls, 'cached, 2nd round'):.2f}s")
# Q4.6 ★ Why does the cache pay here and not in Q4.5? (What does each action redo without the cache? Look at the
#      Jobs tab: how many jobs scan the JSON files in each round?) What would you lose if `polls` did not fit in memory?
wait_for_enter("Explore the Spark UI (Jobs, Stages, SQL, Storage), then press Enter to stop Spark...")
