# Spark lab (ISEP S13): answers (open only after you tried)

One answer per question Q1–Q16 of `LAB.md`, with the ids of `my_answers.py` and `tools/check.py`. Click a line to open it.
**Try first**: write your short answer in `my_answers.py`, run `python tools/check.py`, read the hint of each ✗; then compare here.
Numbers come from the reference run (PySpark 4.3.0, Java 17, `local[4]`, the lab lake). **Times change from one laptop to another; plans and counts do not.**

## Part 1.1: RDDs

<details><summary>Q1: jobs after parallelize / map / filter</summary>
<!-- answer: written -->

**0 jobs.** `map` and `filter` are **transformations**: Spark only records them in the lineage (the plan). Nothing runs until an **action** (`collect`, `count`, `take`, `write`…) asks for a result. This laziness lets Spark see the whole chain before running it.
</details>

<details><summary>Q2 and Q2b: jobs, stages, tasks of <code>collect()</code></summary>
<!-- answer: written -->

**1 job, 1 stage, 4 tasks.** One action = one job. The number of tasks = the number of **partitions** of the RDD: `parallelize` in a `local[4]` shell makes 4 (`getNumPartitions()` = 4), one task per partition, run on the 4 cores.
**Q2b b)** `map` and `filter` are **narrow** transformations: each output partition needs exactly one input partition, so Spark **pipelines** them in the same task, row after row, with no data exchanged between partitions. A new stage only starts at a **shuffle** (wide transformation). In PySpark the lineage shows both lambdas as one `PythonRDD`: they run together in the same Python worker.
</details>

<details><summary>Q3 and Q3b: the word count</summary>
<!-- answer: written -->

**2 stages** (1 task each here: the station file is small). In `toDebugString` the indentation changes (`+-`) between `PairwiseRDD` / `ShuffledRDD`: that is the **`reduceByKey`**. All the occurrences of one word must meet in the same partition, so the first stage writes its `(word, 1)` pairs to shuffle files, and the second stage reads them grouped by key. A shuffle = a stage boundary.
**Q3b: `de`** (45), then `place` 35, `du` 19, `jean` 15, `saint` 12.
</details>

## Part 1.2: DataFrames, and what a Python function costs

<details><summary>Q4 and Q4b: schema and number of tasks</summary>
<!-- answer: written -->

`fetched_at` is a **`timestamp`**: the type comes from the Parquet files written by pandas (Parquet stores its schema in the file footer, so nothing is inferred and nothing is declared). 114,000 rows, 570 files, but only **18 partitions** (18 tasks in the Stages tab): the files are tiny (a few KB), and Spark packs several files into one partition, up to `spark.sql.files.maxPartitionBytes` (128 MB), counting each file as at least `spark.sql.files.openCostInBytes` (4 MB). One task per file would spend more time starting tasks than reading.
</details>

<details><summary>Q5: rows and polls per day</summary>
<!-- answer: written -->

2026-11-16: **58,400 rows, 287 polls**; 2026-11-17: 55,600 rows, 271 polls; 200 stations. Not 57,600 = 200 × 288:
- **more rows** than polls × stations: a **retried** API call stores the same poll twice (the `_retry` files, Q7);
- **fewer polls** than 288: some calls failed or returned truncated JSON, so those 5-minute polls are missing (the feed outage of the night of 17/11, and the 2 unreadable files).
</details>

<details><summary>Q6a: <code>PushedFilters</code> and <code>BatchEvalPython</code></summary>
<!-- answer: written -->

Both filters count **5,812** rows. Column plan: `PushedFilters: [IsNotNull(num_bikes_available), IsNotNull(is_renting), EqualTo(num_bikes_available,0), EqualTo(is_renting,1)]`: the Parquet reader skips row groups and rows itself. UDF plan: `PushedFilters: []`, then `BatchEvalPython [is_empty(...)]` and `Filter pythonUDF0`.
**b)** Catalyst (the optimiser) understands Column expressions, so it can translate `num_bikes_available = 0` into a Parquet predicate. A Python function is a **black box**: Spark cannot know what it does, so it must read every row, send it to Python, and filter on the answer.
</details>

<details><summary>Q6b and Q6c: the four timings</summary>
<!-- answer: written -->

Reference run on 10 M rows: pickled Python UDF ≈ 620 ms, Arrow UDF ≈ 280 ms, pandas UDF ≈ 245 ms, **Column ≈ 31 ms** (the order is stable, the values are not).
**Q6c c)** A plain UDF **pickles** each row, sends it to a Python worker and back. Arrow and pandas UDFs send **columnar batches** (Apache Arrow), so far less serialisation per row, and pandas works on whole vectors. What they do **not** change: the data still **leaves the JVM** to a Python process and comes back, and the filter still **cannot be pushed down** (still a black box).
When is a UDF worth it? Only when no built-in function does the job (a Python library, complex parsing). Look first in `pyspark.sql.functions` (hundreds of functions: dates, strings, regex, arrays, JSON); if you must, prefer a pandas UDF. Since PySpark 4, a plain `@F.udf` is Arrow-optimised by default (`spark.sql.execution.pythonUDF.arrow.enabled` = `true`): the lab sets `useArrow=False` to show the classic case.
</details>

## Part 1.3: Spark SQL

<details><summary>Q7: two different counts</summary>
<!-- answer: written -->

114,000 rows but **111,600** distinct (station, poll). The folder contains files such as `…_retry.parquet`: when the API call timed out, the DAG called it again and stored **both** answers, so 2,400 (station, poll) pairs appear twice. Your project has the same problem: deduplicate on the business key (`station_id`, `fetched_at`), never trust "one file = one poll".
</details>

<details><summary>Q8: the 5 stations most often empty</summary>

```sql
SELECT station_id,
       COUNT(*) AS polls,
       SUM(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END) AS empty_polls,
       ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct
FROM station_poll
WHERE is_renting = 1
GROUP BY station_id
ORDER BY empty_pct DESC, station_id
LIMIT 5
```
`20636368032 | 558 | 128 | 22.9`, then `653140345` (19.2), `102343591` (19.0), `37815204` (18.8), `1055553396` (18.8). `station_id` as the second sort key makes the tie at 18.8 reproducible.
</details>

## Part 1.4: shuffles and caching

<details><summary>Q9: the three <code>Exchange</code>s</summary>
<!-- answer: written -->

**3 shuffles**, read from the bottom up: `Exchange hashpartitioning(station_id, fetched_at, …, 200)` for the **`DISTINCT`** of `station_poll` (same rows must meet), `Exchange hashpartitioning(hour, 200)` for the **`GROUP BY`**, `Exchange rangepartitioning(hour ASC, 200)` for the global **`ORDER BY`** (ranges of hours per partition, so that the partitions are sorted among themselves). `200` = `spark.sql.shuffle.partitions`, the default number of partitions after a shuffle.
</details>

<details><summary>Q10: AQE and <code>AQEShuffleRead coalesced</code></summary>
<!-- answer: written -->

`collect()` ran **5 small jobs** (tasks per job `[18]`, `[18, 2]`, `[18, 2, 1]`, `[18, 2, 1]`, `[18, 2, 1, 1]`), not 200 tasks after each shuffle.
**b)** Adaptive Query Execution runs the query **stage by stage**: after each shuffle it measures the real size of the shuffle output (a few KB here) and **coalesces** the 200 planned partitions into 1 or 2 tasks: `AQEShuffleRead coalesced` in the final plan (`isFinalPlan=true`). Each query stage shows as a job in the Jobs tab, hence the many small jobs: for DataFrames and SQL, read the **SQL / DataFrame** tab.
</details>

<details><summary>Q11: the four times of the cache</summary>
<!-- answer: written -->

Indicative: 481 / 445 / **852** / 153 ms. Runs 1 and 2 read the files and deduplicate each time. **b)** Run 3 (just after `cache()`, which is lazy) computes the result **and** stores every partition in memory: the extra work makes it the slowest. Run 4 reads from memory. Storage tab: `station_poll`, 200 / 200 partitions cached (the partitions after the `DISTINCT` shuffle), ≈ 1.6 MB, `Disk Memory Deserialized 1x Replicated`. The new query shows `InMemoryTableScan` instead of `FileScan parquet`.
Cache when the same intermediate result is used **several times** in one application (the deduplicated polls feeding three `usage` tables in your job). Caching is useless (or harmful) for a result used **once**, or when the source is already fast and small: you pay the storing for nothing.
</details>

## Part 1.5: one optimisation

<details><summary>Q12: sort-merge join → broadcast hash join</summary>
<!-- answer: written -->

BEFORE: `SortMergeJoin`, with an `Exchange hashpartitioning(station_id, 200)` **and** a `Sort` on **both** sides; the last job has 4 stages. AFTER `F.broadcast(stations)`: **`BroadcastHashJoin … BuildRight`** with a `BroadcastExchange` on the small side; the big side is **not shuffled** any more (3 stages). One sentence for the report: *the small station table is copied once to every executor, so the 111,600 polls are joined where they are, without being shuffled and sorted by `station_id`.* At this size the time gain is small and noisy: **the plan is the evidence, not the stopwatch.**
Default threshold: **10 MB** (`10485760b`). Spark does not broadcast everything: a broadcast table goes through the **driver's memory** and is copied to **every** executor; a big table would fill the memory of each of them and the network.
</details>

<details><summary>Q13: where station 102343591 went</summary>
<!-- answer: written -->

The `left_anti` join shows **`102343591`** and **`214109662`**: they are in the feed but **not in the reference file** `StationInformation`. The inner join of `emptiest()` silently drops their 1,116 poll rows. A **LEFT (outer) join** keeps them, with `name` and `capacity` NULL: that is blank 4 of Part 2 (`known_station = name IS NOT NULL`).
</details>

## Part 2: Spark in your project

<details><summary>Blanks 1–5: what <code>check_part2.py</code> checks</summary>

The five blanks of the reference `combine_velib.py`:

```python
def write(df: DataFrame, path: str) -> None:
    # BLANK 5
    df.coalesce(1).write.mode("overwrite").parquet(path)

# BLANK 1
spark.read.parquet(status_path).createOrReplaceTempView("station_status")
spark.read.parquet(information_path).createOrReplaceTempView("station_information")

# BLANK 2
most_often_empty = spark.sql("""
  SELECT station_id, COUNT(*) AS polls,
         SUM(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END) AS empty_polls,
         ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct
  FROM station_poll
  WHERE is_renting = 1
  GROUP BY station_id
  ORDER BY empty_pct DESC, station_id
  LIMIT 10""")

# BLANK 3
occupancy_by_hour = spark.sql("""
  SELECT HOUR(fetched_at) AS hour,
         COUNT(DISTINCT fetched_at) AS polls,
         ROUND(100 * AVG(num_bikes_available / NULLIF(num_bikes_available + num_docks_available, 0)), 1)
           AS occupancy_pct,
         ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct
  FROM station_poll
  WHERE is_renting = 1
  GROUP BY HOUR(fetched_at)
  ORDER BY hour""")

# BLANK 4
joined = (per_station.join(F.broadcast(stations), on="station_id", how="left")
          .withColumn("known_station", F.col("name").isNotNull())
          .withColumn("day", F.to_date(F.lit(day), "yyyyMMdd")))
```

1. `spark.read.parquet(...)` of both folders of the day (each is one flat folder; `recursiveFileLookup` is not needed there), `createOrReplaceTempView("station_status")` / `("station_information")`.
2. The Q8 query on the deduplicated `station_poll` view, `LIMIT 10`.
3. Per `HOUR(fetched_at)`: `COUNT(DISTINCT fetched_at) AS polls`, `ROUND(100 * AVG(num_bikes_available / NULLIF(num_bikes_available + num_docks_available, 0)), 1) AS occupancy_pct`, `ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct`. `NULLIF` turns a 0 denominator into NULL instead of an error, and `AVG` ignores NULLs.
4. A **left** join of the per-station figures with `F.broadcast(stations)` on `station_id`, `known_station = F.col("name").isNotNull()`, `day = F.to_date(F.lit(day), "yyyyMMdd")`.
5. `df.coalesce(1).write.mode("overwrite").parquet(path)`: one file per folder, and a rerun **replaces** the day (idempotent: Airflow can retry the task).

Reference: 16/11 first station `653140345` 29.6%, 199 stations, 2 unknown; 17/11 first `20636368032` 39.5%, 196 stations, 2 unknown.
</details>

<details><summary>Q14: empty more than 15% on both days</summary>

```sql
SELECT d1.station_id, d1.name, d1.capacity, d1.empty_pct AS empty_pct_d1, d2.empty_pct AS empty_pct_d2
FROM station_daily_report d1 JOIN station_daily_report d2
  ON d1.station_id = d2.station_id AND d2.day = d1.day + 1          -- date + integer = the next day
WHERE d1.empty_pct > 15 AND d2.empty_pct > 15
ORDER BY d1.empty_pct + d2.empty_pct DESC
```
**5 stations**; one of them is `102343591`, with `name` NULL: an unknown station, kept because the job uses a LEFT join.
</details>

<details><summary>Q15: the emptiest hour of each day</summary>

```python
usage = f"{lake}/usage/velibAnalysis"
spark.sql(f"""CREATE OR REPLACE TEMP VIEW occupancy_by_hour USING parquet
              OPTIONS (path '{usage}/OccupancyByHour', recursiveFileLookup 'true')""")
spark.sql("""CREATE OR REPLACE TEMP VIEW occupancy_by_day_hour AS
             SELECT regexp_extract(input_file_name(), '/([0-9]{8})/', 1) AS day, * FROM occupancy_by_hour""")
spark.sql("""
  SELECT day, hour, empty_pct, occupancy_pct FROM (
    SELECT *, RANK() OVER (PARTITION BY day ORDER BY empty_pct DESC) AS r
    FROM occupancy_by_day_hour)
  WHERE r = 1 ORDER BY day, hour""").show()
```
2026-11-16: **9:00** (13.5% of stations empty: the morning rush has emptied the residential stations). 2026-11-17: **20:00 and 21:00** tie at 8.2%: `RANK` gives both rows the rank 1, so the query returns 3 rows for 2 days. `input_file_name()` gives the path of the file each row comes from: the day is in the folder name, and the first view turns it into a `day` column.
</details>

<details><summary>Q15b: exactly one hour per day, the earliest on a tie</summary>

```python
usage = f"{lake}/usage/velibAnalysis"
spark.sql(f"""CREATE OR REPLACE TEMP VIEW occupancy_by_hour USING parquet
              OPTIONS (path '{usage}/OccupancyByHour', recursiveFileLookup 'true')""")
spark.sql("""CREATE OR REPLACE TEMP VIEW occupancy_by_day_hour AS
             SELECT regexp_extract(input_file_name(), '/([0-9]{8})/', 1) AS day, * FROM occupancy_by_hour""")
spark.sql("""
  SELECT day, hour, empty_pct FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY day ORDER BY empty_pct DESC, hour) AS rn
    FROM occupancy_by_day_hour)
  WHERE rn = 1 ORDER BY day""").show()
```
**2 rows**: 2026-11-16 → 9:00 (13.5%), 2026-11-17 → **20:00** (8.2%; 21:00 has the same value and is dropped). Two changes do the work. `ROW_NUMBER` never gives the same number twice in a group, so `rn = 1` keeps exactly one row per day. The second column of the `ORDER BY`, `hour`, is the **tie rule**: the earliest hour gets number 1. Without it the query still returns one row per day, but Spark may pick either tied hour and the dashboard could change from one run to the next. Choose by the question: `RANK` for "show every winner", `ROW_NUMBER` + a tie rule for "one row per group".
</details>

<details><summary>Q16: unknown stations</summary>

```python
spark.sql("SELECT day, station_id, polls FROM station_daily_report WHERE NOT known_station ORDER BY day, station_id").show()
```

`102343591` and `214109662`, on **both** days (287 and 271 polls). In a real company you tell the **owner of the reference data** (the team that publishes `station_information`, a data contract issue): the feed knows stations that the reference does not, so either the reference is late (new stations) or the feed sends wrong ids. The LEFT join is right in the job: it **keeps** the facts and flags them (`known_station = false`) instead of silently losing 1,116 polls; the dashboard can filter them, and the data-quality report can count them.
</details>
