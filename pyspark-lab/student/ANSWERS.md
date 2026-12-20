# PySpark lab: answers (open only after you tried)

One answer per question (`Q…`, written in `my_answers.py`) and per step (`Step …`, the code of the part scripts), with the ids of `LAB.md`. Click a line to open it.
**Try first**: write your answer, run `python check_results.py`, read the hint of each ✗; then compare here. Nothing in this lab is graded.
Numbers come from the reference run (PySpark 4.3.0); times change from one laptop to another.
Slide numbers = full course deck `pyspark-intro-2027.pptx`; in another version find the slide by its title (table "Finding a slide of the deck" in `LAB.md`).

## Part 0: first look

<details><summary>Q0.1: stations in one poll</summary>
<!-- answer: written -->

**200.** `F.size("data.stations")` prints `n_stations = 200`: one poll file is **one row** holding an **array** of 200 stations. That is why the lab needs `explode` (step 1.3).
</details>

<details><summary>Q0.2: type of <code>data.stations</code></summary>
<!-- answer: written -->

**c) an array of structs, one element per station.** `printSchema()` shows `stations: array`, then `element: struct` with the station fields under it.
</details>

<details><summary>Q0.3: <code>[{NULL, 17}, {8, NULL}]</code></summary>
<!-- answer: written -->

**d)** In the raw file each element is `{"mechanical": 6}` or `{"ebike": 5}`: one key only. Spark gives the array one element type with both keys, `struct<ebike, mechanical>` (alphabetical order in an inferred schema), so the key that is absent shows as `NULL`. Step 1.3 adds up the `ebike` entries with `F.aggregate` (given).
</details>

<details><summary>Q0.4: which spelling to keep</summary>
<!-- answer: written -->

**b) the snake_case fields.** The operator publishes the GBFS fields (General Bikeshare Feed Specification, the open standard: `num_bikes_available`) **and** a vendor copy in camelCase (`numBikesAvailable`). Keep the standard: the camelCase copy disappears from the feed on 17/11 at 12:00 (schema drift), and a pipeline built on it would break.
</details>

<details><summary>Q0.5: jobs of the whole script</summary>
<!-- answer: written -->

**5 jobs** (Spark UI, PySpark 4.3.0):
1. `spark.read.json(one_file)`: Spark reads the file to infer the schema (no schema given);
2. the first `show()`;
3. the second `show()` (after `explode`);
4. and 5. `busy.count()`: with Adaptive Query Execution the stage before the shuffle runs as its own job, then the final count (one stage shows as *skipped*).

`printSchema()` and `filter()` run no job: the first only prints the plan's schema, the second is a transformation. The UI names the jobs after Spark's internals (`json at <unknown>:0`, `showString at <unknown>:0`, `$anonfun$withThreadLocalCaptured$1 at <unknown>:0` for `count()`), not after your Python lines: match them by order.
</details>

## Part 1: raw → fmt

<details><summary>Q1.1: extra column of the inferred schema</summary>
<!-- answer: written -->

**`_corrupt_record`.** While inferring the schema, Spark met records it could not parse (2 truncated files). In the default `PERMISSIVE` mode it adds a string column `_corrupt_record` with the raw text of each bad record (LAB.md box "Read modes").
</details>

<details><summary>Q1.2: counters with two spellings</summary>
<!-- answer: written -->

**2:** `num_bikes_available` / `numBikesAvailable` and `num_docks_available` / `numDocksAvailable` (see Q0.4).
</details>

<details><summary>Q1.3: why not infer the schema in production</summary>
<!-- answer: written -->

**c)** Inference reads **every** file before the first job (slow on a real lake: here it scans 573 files to guess types), and its result depends on the data: a new field, a type change, a file with only nulls, and the schema changes between two runs without anyone deciding it. In production the schema is a **contract**, written in the code (`STATUS_SCHEMA` in `common.py`). Course deck slide 41 "Common pitfalls": "schema changes between runs".
</details>

<details><summary>Step 1.2: files read / unreadable files</summary>

The cell `1.2` of the reference solution:

```python
raw = (
    spark.read.schema(STATUS_SCHEMA)
    .option("recursiveFileLookup", "true")      # the folder holds one sub-folder per day
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .json(RAW_STATUS)
    .withColumn("source_file", F.col("_metadata.file_path"))
    .cache()    # Spark refuses queries that only touch _corrupt_record on a raw JSON scan; caching avoids that
)
n_files = raw.select("source_file").distinct().count()
corrupt = raw.filter(F.col("_corrupt_record").isNotNull())
print("files read:", n_files, "| unreadable files:", corrupt.count())
record("1.2", [n_files, corrupt.count()])                          # 572 files, 2 unreadable
corrupt.select("source_file").show(truncate=False)
```

`n_files = raw.select("source_file").distinct().count()` → **572** files (the 2 corrupt ones still give a row each, with only `_corrupt_record` filled), and `corrupt = raw.filter(F.col("_corrupt_record").isNotNull())` → **2**: `station_status_20261116T083500.json` and `station_status_20261117T053500.json`, both truncated. `source_file` comes from `_metadata.file_path`, a hidden column of every file source.
</details>

<details><summary>Q1.4: FAILFAST</summary>
<!-- answer: written -->

**d)** The job stops at the first corrupt file with `Malformed records are detected in record parsing`. Nothing is written.
</details>

<details><summary>Q1.5: why PERMISSIVE in a lake</summary>
<!-- answer: written -->

**a)** A lake receives what the source sends. Two truncated files must not stop the 570 good ones: `PERMISSIVE` keeps going and puts the bad records aside in `_corrupt_record`, we **count** them (step 1.2) and send them to quarantine or to the source team. `FAILFAST` is for inputs that must be perfect (a config file, a contract test); `DROPMALFORMED` hides the problem.
</details>

<details><summary>Step 1.3: rows after flatten</summary>

The cell `1.3` of the reference solution:

```python
good = raw.filter(F.col("_corrupt_record").isNull())
status = good.select(
    F.timestamp_seconds("lastUpdatedOther").alias("polled_at"),
    F.explode("data.stations").alias("s"),
).select(
    "polled_at",
    F.col("s.station_id").alias("station_id"),
    F.col("s.stationCode").alias("station_code"),
    F.col("s.num_bikes_available").alias("bikes"),
    # num_bikes_available_types = [{"mechanical": 6}, {"ebike": 5}]: add up the ebike entries
    F.aggregate("s.num_bikes_available_types", F.lit(0), lambda acc, x: acc + F.coalesce(x["ebike"], F.lit(0))).alias("ebikes"),
    F.col("s.num_docks_available").alias("docks"),
    (F.col("s.is_installed") == 1).alias("is_installed"),
    (F.col("s.is_renting") == 1).alias("is_renting"),
    (F.col("s.is_returning") == 1).alias("is_returning"),
    F.timestamp_seconds("s.last_reported").alias("last_reported_at"),
)
print("rows after flatten:", status.count())
record("1.3", status.count())                                      # 114,000 = 570 readable polls x 200 stations
```

**114,000** = 570 readable polls × 200 stations. Each new column needs a name: `F.col("s.num_bikes_available").alias("bikes")`, `(F.col("s.is_renting") == 1).alias("is_renting")`, `F.timestamp_seconds("s.last_reported").alias("last_reported_at")`. Without `.alias`, Spark names the boolean `(s.is_renting = 1)` and Part 2 cannot find `is_renting` (the checker's "column names" line catches it).
</details>

<details><summary>Step 1.4: duplicates removed</summary>

The cell `1.4` of the reference solution:

```python
before = status.count()
status = status.dropDuplicates(["station_id", "polled_at"])
print("duplicates removed:", before - status.count())
record("1.4", before - status.count())                             # 2,400 = 12 retry files x 200 stations
```

`status.dropDuplicates(["station_id", "polled_at"])` → **2,400** = 12 retry files × 200 stations. A poll **of a station** is identified by the station *and* the poll time. With `station_id` only you keep one row per station (113,800 removed); with `polled_at` only, one row per poll (113,442 removed).
</details>

<details><summary>Step 1.5: station_information rows</summary>

The cell `1.5` of the reference solution:

```python
info = (
    spark.read.schema(INFO_SCHEMA).option("recursiveFileLookup", "true").json(RAW_INFO)
    .select(F.explode("data.stations").alias("s")).select("s.*")
    .withColumnRenamed("stationCode", "station_code")
)
info.write.mode("overwrite").parquet(FMT_INFO)
info = spark.read.parquet(FMT_INFO)
```

Given code: **198** stations in the reference data (the 200 stations of the feed minus the 2 "orphans" that step 1.6 finds).
</details>

<details><summary>Step 1.6: rejected rows by reason</summary>

```python
reason = (F.when(F.col("capacity").isNull(), "unknown_station")
           .when((F.col("bikes") < 0) | (F.col("docks") < 0), "negative_value")
           .when(F.col("bikes") > F.col("capacity"), "over_capacity"))
```
→ **unknown_station 1,116** (2 stations × 558 polls), **negative_value 18**, **over_capacity 14**. The join must be a **left** join: an inner join drops the 1,116 orphan rows silently, and `unknown_station` never appears.
</details>

<details><summary>Step 1.6b: toy rows with the swapped rules</summary>

The cell `1.6b` of the reference solution:

```python
toy = spark.createDataFrame(
    [(1, -1, 3, None),      # unknown station AND negative bikes
     (2, -1, 3, 20),        # negative bikes only
     (3, 50, 0, 20)],       # over capacity only
    "station_id long, bikes int, docks int, capacity int")
toy.withColumn("reject_reason", reason).show()
swapped = (F.when((F.col("bikes") < 0) | (F.col("docks") < 0), "negative_value")
           .when(F.col("capacity").isNull(), "unknown_station")
           .when(F.col("bikes") > F.col("capacity"), "over_capacity"))
toy_swapped = toy.withColumn("reject_reason", swapped)
toy_swapped.show()
record("1.6b", [r["reject_reason"] for r in toy_swapped.orderBy("station_id").collect()])
# Row 1 changes: unknown_station -> negative_value. With the swapped order, every orphan row with a bad value would be
# counted as a sensor error, the unknown_station count would shrink, and the reference-data team would miss stations.
```

`swapped` = the same chain with the first two `.when` exchanged (`negative_value` first). The toy table then shows `negative_value, negative_value, over_capacity` (instead of `unknown_station, negative_value, over_capacity`).
</details>

<details><summary>Q1.6: toy row that changes reason</summary>
<!-- answer: written -->

**Row 1** (unknown station **and** -1 bikes): `unknown_station` in the lab order, `negative_value` once the rules are swapped. Rows 2 and 3 break one rule only, so the order does not matter for them.
</details>

<details><summary>Q1.7: rule that must come first</summary>
<!-- answer: written -->

**`unknown_station`.** Without reference data no other check is meaningful (no capacity to compare with), and the fix is upstream: the team that owns the station list. With `negative_value` first, orphan rows with a bad sensor value would be counted as sensor errors, the `unknown_station` count would shrink, and the reference-data team would never hear about the missing stations.
</details>

<details><summary>Q1.8: why keep the rejected rows</summary>
<!-- answer: written -->

**b)** Rejected rows are a **quarantine**: each reason has an owner who can count it, fix the cause and replay the rows. A silent drop hides the problem: nobody knows that 1,116 rows of two stations never reach the reports.
</details>

<details><summary>Q1.9: why raw is never modified</summary>
<!-- answer: written -->

**c)** `raw` is the only copy of what the source sent. When a step has a bug (a wrong dedup key, a wrong rule), you fix the code and **rebuild fmt from raw**. If raw had been cleaned in place, the original data would be lost.
</details>

<details><summary>Step 1.7: the fmt table</summary>

```python
(valid.withColumn("date", F.to_date("polled_at"))
      .repartition("date")
      .write.mode("overwrite").partitionBy("date").parquet(FMT_STATUS))
```
→ **110,452** rows: 287 polls / 56,808 rows on 2026-11-16 and 271 polls / 53,644 rows on 2026-11-17 (the dates are Paris dates: the session time zone is `Europe/Paris`), no duplicate (station, poll), and the columns `station_id, polled_at, bikes, docks, is_renting, date` that Parts 2–3 use.
</details>

<details><summary>Q1.10: date= folders in fmt</summary>
<!-- answer: written -->

**2:** `date=2026-11-16` and `date=2026-11-17`, one Parquet file each (thanks to `repartition("date")`), plus a `_SUCCESS` marker file. A query on one day reads one folder (Part 4, Q4.3).
</details>

<details><summary>Q1.11: smaller on disk</summary>
<!-- answer: written -->

**b) fmt (Parquet).** About 32 MB of JSON in `data/raw` against well under 1 MB of Parquet in `data/fmt` on the reference run: Parquet is columnar, typed (no field names repeated in every record) and compressed.
</details>

## Part 2: fmt → agg

<details><summary>Step 2.1: enriched rows</summary>

```python
enriched = (status.join(F.broadcast(info), "station_id")
            .filter(F.col("is_renting"))
            .withColumn("hour", F.hour("polled_at"))
            .withColumn("fill_rate", F.col("bikes") / F.col("capacity"))
            .withColumn("is_empty", (F.col("bikes") == 0).cast("int")))
```
→ **109,083** rows: the 110,452 fmt rows minus the polls of closed stations (`is_renting` false). In fmt `is_renting` is a real boolean: `.filter("is_renting")`, not `"is_renting = 1"`.
</details>

<details><summary>Q2.3: why broadcast the station table</summary>
<!-- answer: written -->

**d)** The station table is tiny (198 rows): `F.broadcast` copies it to every executor, so the 110 k status rows stay where they are. The plan shows a `BroadcastHashJoin` and no `Exchange` of `status`. Course deck slide 44 "Join strategies".
</details>

<details><summary>Step 2.2: hourly occupancy</summary>

The cell `2.2` of the reference solution:

```python
occupancy = enriched.groupBy("station_id", "date", "hour").agg(
    F.count("*").alias("polls"),
    F.round(F.avg("fill_rate"), 3).alias("avg_fill_rate"),
    F.min("bikes").alias("min_bikes"),
    F.sum("is_empty").alias("empty_polls"),
)
occupancy.write.mode("overwrite").parquet(AGG_OCCUPANCY)
print("station-hours:", occupancy.count())
occupancy.orderBy("station_id", "date", "hour").show(5)
```

`enriched.groupBy("station_id", "date", "hour").agg(F.count("*").alias("polls"), F.round(F.avg("fill_rate"), 3).alias("avg_fill_rate"), F.min("bikes").alias("min_bikes"), F.sum("is_empty").alias("empty_polls"))` → **9,384** rows (station × date × hour).
</details>

<details><summary>Step 2.3: emptiest station</summary>

The cell `2.3` of the reference solution:

```python
top_empty = (
    enriched.groupBy("station_id", "name")
    .agg(F.count("*").alias("polls"), F.round(F.avg("is_empty"), 4).alias("empty_share"))
    .orderBy(F.desc("empty_share"), "station_id")        # station_id breaks ties: the result is deterministic
    .limit(10)
)
top_empty.show(truncate=False)
first = top_empty.first()
record("2.3", [first["name"], first["empty_share"]])               # Victor Cousin - Cujas, 0.2294
```

`enriched.groupBy("station_id", "name").agg(F.count("*").alias("polls"), F.round(F.avg("is_empty"), 4).alias("empty_share")).orderBy(F.desc("empty_share"), "station_id").limit(10)` → #1 **Victor Cousin - Cujas**, empty in **22.94%** of its 558 polls. `station_id` in the `orderBy` breaks the ties (several stations at 0.1882, 0.1703, 0.1631), so the top 10 is the same at every run.
</details>

<details><summary>Step 2.4: the daily rhythm</summary>

The cell `2.4` of the reference solution:

```python
rhythm = (
    enriched.withColumn("is_full", (F.col("docks") == 0).cast("int"))
    .groupBy("hour")
    .agg(F.round(F.avg("fill_rate"), 4).alias("avg_fill_rate"),
         F.round(F.avg("is_empty"), 4).alias("empty_share"),
         F.round(F.avg("is_full"), 4).alias("full_share"))
    .orderBy("hour")
)
rhythm.write.mode("overwrite").parquet(AGG_PROFILE)
rhythm.show(24)
```

`enriched.withColumn("is_full", (F.col("docks") == 0).cast("int")).groupBy("hour").agg(F.round(F.avg("fill_rate"), 4).alias("avg_fill_rate"), F.round(F.avg("is_empty"), 4).alias("empty_share"), F.round(F.avg("is_full"), 4).alias("full_share"))` → 24 rows, `empty_share` from 0.0049 (hour 6) to 0.1019 (hour 9).
</details>

<details><summary>Q2.1: hour with the most empty stations</summary>
<!-- answer: written -->

**Hour 9** (`empty_share` 0.1019: the morning commute empties the residential stations), then 10 (0.0902) and the evening, 20–21 (0.083–0.084). Full stations peak in the evening (hour 21, 6.5%).
</details>

<details><summary>Q2.2: the dip around 5–6 a.m.</summary>
<!-- answer: written -->

**c)** A rebalancing truck refills the stations at 04:30 (step 3.6 finds it) and almost nobody rides at night: `empty_share` falls to 0.0051 at 5 and 0.0049 at 6.
</details>

<details><summary>Step 2.5: the same question in SQL</summary>

```sql
SELECT station_id, name, COUNT(*) AS polls, ROUND(AVG(is_empty), 4) AS empty_share
FROM enriched GROUP BY station_id, name
ORDER BY empty_share DESC, station_id LIMIT 10
```
→ `True`. Same columns, same rounding, same order: otherwise `exceptAll` finds differences.
</details>

<details><summary>Q2.4: DataFrame vs SQL</summary>
<!-- answer: written -->

**a)** Both build the same logical plan, optimised by the same optimiser (Catalyst): same physical plan (compare the two `explain()`), same result. Pick the one your team reads best (course deck slide 52 "Spark SQL").
</details>

## Part 3: empty-station events

<details><summary>Step 3.1: rows with a previous poll</summary>

The cell `3.1` of the reference solution:

```python
w = Window.partitionBy("station_id").orderBy("polled_at")
with_prev = status.select("station_id", "polled_at", "bikes", F.lag("bikes").over(w).alias("prev_bikes")) \
                  .filter(F.col("prev_bikes").isNotNull())            # the first poll of a station has no previous one
record("3.1", with_prev.count())                                   # 108,886
```

`status.select("station_id", "polled_at", "bikes", F.lag("bikes").over(w).alias("prev_bikes")).filter(F.col("prev_bikes").isNotNull())` → **108,886**: the first poll of each station has no previous one, so `lag` gives `null` there.
</details>

<details><summary>Step 3.2: polls with a change</summary>

The cell `3.2` of the reference solution:

```python
changes = with_prev.filter(F.col("bikes") != F.col("prev_bikes"))
print("polls with a change:", changes.count(), "of", with_prev.count())
record("3.2", changes.count())                                     # 24,268
changes.groupBy("station_id").count().orderBy(F.desc("count"), "station_id").show(5)
```

`with_prev.filter(F.col("bikes") != F.col("prev_bikes"))` → **24,268** of 108,886 polls (about 1 in 4.5): the other polls repeat the same number. That is the Kafka lab's exercise 2: send only what changed.
</details>

<details><summary>Step 3.3: events by type</summary>

```python
events = (with_prev
    .withColumn("event", F.when((F.col("prev_bikes") > 0) & (F.col("bikes") == 0), "became_empty")
                          .when((F.col("prev_bikes") == 0) & (F.col("bikes") > 0), "no_longer_empty"))
    .filter(F.col("event").isNotNull())
    .select("station_id", "polled_at", "event"))
```
→ **784 became_empty / 770 no_longer_empty**, the same numbers as the Kafka lab's exercise 3. Why 14 more "became empty"? 16 stations are still empty at the end of the data (no "no longer empty" after their last event) and 2 were already empty at the start (their first event is "no longer empty"): 16 − 2 = 14.
</details>

<details><summary>Q3.3: an event during the outage</summary>
<!-- answer: written -->

**c)** `lag()` reads the previous **row** of the station, whatever the time between them. A station that emptied during the 02:10–03:25 outage shows its `became_empty` at 03:30, the first poll after the hole. The event time is a *poll* time, not the real time.
</details>

<details><summary>Step 3.4 ★: empty periods</summary>

The cell `3.4` of the reference solution:

```python
w_ev = Window.partitionBy("station_id").orderBy("polled_at")
durations = (
    events.withColumn("next_event", F.lead("event").over(w_ev))
          .withColumn("next_at", F.lead("polled_at").over(w_ev))
          .filter((F.col("event") == "became_empty") & (F.col("next_event") == "no_longer_empty"))   # drops periods still open at the end
          .withColumn("minutes_empty", (F.col("next_at").cast("long") - F.col("polled_at").cast("long")) / 60)
)
summary = durations.agg(F.count("*").alias("empty_periods"), F.round(F.avg("minutes_empty"), 1).alias("avg_min"),
                        F.round(F.expr("percentile_approx(minutes_empty, 0.5)"), 1).alias("median_min"))
summary.show()
n_periods, avg_minutes = summary.first()["empty_periods"], summary.first()["avg_min"]
record("3.4", [n_periods, avg_minutes])                            # 768 periods, 34.6 min on average
(durations.join(info, "station_id")
          .select("station_id", "name", "polled_at", "minutes_empty")
          .orderBy(F.desc("minutes_empty"), "station_id").show(5, truncate=False))
```

On `events`, `lead("event")` and `lead("polled_at")` over the same window; keep `became_empty` followed by `no_longer_empty`; minutes = `(next_at.cast("long") - polled_at.cast("long")) / 60` → **768** periods (784 minus the 16 periods still open at the end of the data), average **34.6** min, median 20.1 min. Longest: 545 min (Wurtz - Tolbiac, emptied in the evening, refilled by the truck).
</details>

<details><summary>Step 3.5: holes in the feed</summary>

```python
polls = status.select("polled_at").distinct()
w_all = Window.orderBy("polled_at")
gaps = (polls.withColumn("prev_poll", F.lag("polled_at").over(w_all))
             .withColumn("gap_minutes", (F.col("polled_at").cast("long") - F.col("prev_poll").cast("long")) / 60)
             .filter(F.col("gap_minutes") > 7.5))
```
→ **3** holes: 10.0 min (16/11 08:30 → 08:40), 85.0 min (17/11 02:05 → 03:30, the outage), 9.9 min (17/11 05:30 → 05:40). Polls are not exactly 5 minutes apart (a few seconds of jitter), hence 9.9.
</details>

<details><summary>Q3.1: No Partition Defined for Window</summary>
<!-- answer: written -->

**a)** `Window.orderBy(...)` without `partitionBy` must sort **all** rows together: Spark moves them to **one** partition, so one task on one core does all the work. Fine for 558 polls; for 560 million rows it is a single-core bottleneck or an out-of-memory. Course deck slide 41 "Common pitfalls".
</details>

<details><summary>Q3.2: the two holes of about 10 minutes</summary>
<!-- answer: written -->

**b)** The missing polls are those of 08:35 on 16/11 and 05:35 on 17/11: the two truncated files of step 1.2. One unreadable file = one missed poll = a 10-minute hole.
</details>

<details><summary>Step 3.6 ★: time of the big jumps</summary>

The cell `3.6` of the reference solution:

```python
jumps = with_prev.filter(F.abs(F.col("bikes") - F.col("prev_bikes")) >= 10)
by_time = jumps.groupBy(F.date_format("polled_at", "HH:mm").alias("time_of_day")).count().orderBy(F.desc("count"), "time_of_day")
by_time.show(5)
truck_time = by_time.first()["time_of_day"]
record("3.6", truck_time)                                          # 04:30: 69 jumps = the rebalancing truck (Q3.4: b)
```

`with_prev.filter(F.abs(F.col("bikes") - F.col("prev_bikes")) >= 10).groupBy(F.date_format("polled_at", "HH:mm").alias("time_of_day")).count().orderBy(F.desc("count"), "time_of_day")` → **04:30**, 69 jumps (and no other time).
</details>

<details><summary>Q3.4 ★: what happens at that time</summary>
<!-- answer: written -->

**b) the rebalancing truck**: 10 bikes or more appear at once, at night, at the same time both days. A customer never returns 10 bikes in 5 minutes.
</details>

## Part 4: what did Spark just do?

<details><summary>Q4.1: what creates the Exchange</summary>
<!-- answer: written -->

**c) `groupBy(...).agg(...)`**: all rows of a key must meet in one partition, so Spark redistributes them by key: `Exchange hashpartitioning(station_id, name, 8)`. The broadcast join only adds a `BroadcastExchange` of the small table; `orderBy(...).limit(10)` becomes `TakeOrderedAndProject` (no full sort). Course deck slides 29–30 "Reading a plan".
</details>

<details><summary>Q4.2: PushedFilters</summary>
<!-- answer: written -->

**b)** Filters handed to the Parquet reader itself (`EqualTo(is_renting,true)`, `IsNotNull(station_id)`): it uses the min / max statistics of each row group to skip data that cannot match. Course deck slide 30 "Reading a plan".
</details>

<details><summary>Q4.3: a filter on date</summary>
<!-- answer: written -->

**c)** The scan now shows `PartitionFilters: [isnotnull(date), (date = 2026-11-16)]`: Spark lists and reads the folder `date=2026-11-16` only; the other day is never opened. Course deck slide 32 "Partitioning on disk".
</details>

<details><summary>Q4.4: tasks reading the Parquet files</summary>
<!-- answer: written -->

**2.** The fmt table has 2 Parquet files (one per date), so the read has 2 partitions (the script prints `partitions of the Parquet read: 2`) and the scan stage runs 2 tasks. After the shuffle: at most 8 tasks (`spark.sql.shuffle.partitions` = 8 in `common.py`), fewer if AQE merges small partitions. Course deck slides 12 and 31 "Vocabulary, Partitions".
</details>

<details><summary>Q4.5: what the cache gives on the small query</summary>
<!-- answer: written -->

**d) Little or no gain.** Measured on the reference laptop: 1st run ≈ 0.9 s (JVM warm-up, code generation), then medians of 5 runs: no cache, before ≈ 0.19 s, **with cache ≈ 0.12 s, no cache, after ≈ 0.12 s**. Compare the last two: no measurable gain. "Before" is slower only because Java was still warming up; comparing it with the cached runs would credit the cache with a gain that is not its own.

The Storage tab shows 2 partitions, 1289.5 KiB (≈ 1.3 MB) in memory. The cached runs really read it (`InMemoryTableScan` in their plan), but reading 2 small Parquet files that the operating system already keeps in memory costs almost nothing, and the join, the shuffle and the sort are still redone. Cache pays when a DataFrame that is costly to rebuild is reused by several actions and fits in memory (Q4.6). Course deck slide 34 "cache() · when it pays".
</details>

<details><summary>Q4.6 ★: why the cache pays for the three questions</summary>
<!-- answer: written -->

**c)** Without cache, each of the 3 actions re-reads and re-parses the 573 JSON files, explodes them, deduplicates (a shuffle) and joins: 12 jobs per round, each scanning the JSON files. With the cache the three actions read memory (`InMemoryTableScan`): 6 jobs, 3 to 4× faster on the 2nd round (0.7–1.0 s → 0.2–0.25 s on the reference laptop). If `polls` did not fit in memory, `cache()` (level MEMORY_AND_DISK for a DataFrame) would put the rest on local disk and the gain would shrink.
</details>

## Part 5: stretch ★

<details><summary>Q5.1 ★: JSON vs Parquet</summary>
<!-- answer: written -->

**b) Parquet.** `count()` on Parquet needs no column (row counts come from the file metadata) and `avg(bikes)` reads one column; on JSON Spark must parse every byte of every file for both (≈ 1.3 s against ≈ 0.1 s on the reference laptop).
</details>

<details><summary>Q5.2 ★: UDF node in the plan</summary>
<!-- answer: written -->

**`BatchEvalPython`**: rows are serialised, sent to a Python worker, and the results sent back to the JVM. The optimiser cannot see inside a Python function (no filter push-down through it). The `F.when` version stays in the JVM: about 3× faster here. Course deck slide 41 "Common pitfalls".
</details>

<details><summary>Q5.3 ★: window with the most bikes returned</summary>
<!-- answer: written -->

**04:00**: the top windows are 04:00–05:00 (27 and 24 "returns" at one station). These are not customers: it is the truck's drop at 04:30, counted as returns. Filter the jumps of 10+ (step 3.6) or name it in the report; never publish it as customer returns.
</details>
