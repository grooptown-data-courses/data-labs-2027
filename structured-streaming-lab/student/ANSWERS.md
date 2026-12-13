# Structured Streaming lab: answers (open only after you tried)

One answer per question (`Q…`, written in `my_answers.py`) and per step (`Step …`), with the ids of `LAB.md`. Click a line to open it.
**Try first**: write your answer, run `python check_results.py`, read the hint of each ✗; then compare here. Nothing in this lab is graded.
Numbers come from the reference run (PySpark 4.3.0, Kafka 4.4.0).

## Part 0: first look

<details><summary>Q0.1: what to do with the binary <code>value</code></summary>
<!-- answer: written -->

**a)** Kafka stores bytes and knows nothing about JSON. `F.col("value").cast("string")` gives the JSON text, then `F.from_json(text, MESSAGE_SCHEMA)` parses it into a struct with typed fields (step 1.2).
</details>

<details><summary>Q0.2: which column is the event time</summary>
<!-- answer: written -->

**b) `polled_at`.** It is the **event time**: when the feed counted the bikes. The Kafka `timestamp` is the **processing time**: when the message reached the broker (today, a few seconds for all 114 000 messages). "Empty stations per hour" is about the bikes, so `polled_at`.
</details>

<details><summary>Q0.3: the <code>polled_at</code> that counts 400</summary>
<!-- answer: written -->

**"00:30"** (`2026-11-16T00:30:00`). The 20 polls sent by `live_producer.py` include the file `station_status_20261116T003000_retry.json`: the same poll, sent a second time.
</details>

<details><summary>Q0.4: where the extra 200 messages come from</summary>
<!-- answer: written -->

**c)** The poller sent the same poll twice, as a retry after a timeout. With **at-least-once** delivery a retry can create duplicates, so the consumer must expect them. Kafka's idempotent producer only removes duplicates of its own internal retries, not a second send by the application.
</details>

<details><summary>Q0.5: the step that removes them</summary>
<!-- answer: written -->

**b) step 1.3**: `withWatermark("polled_at", "10 minutes").dropDuplicates(["station_id", "polled_at"])`. A (station, poll time) pair seen twice is written once: Part 1 removes 2 400 duplicates.
</details>

<details><summary>Q0.6: messages sent before "Streaming: ..."</summary>
<!-- answer: written -->

**d) none.** `startingOffsets=latest` makes a **new** query start at the end of each partition: it reads only what is produced after it started. `earliest` reads the topic from offset 0 (Part 1). The option counts only on the first run: after that the checkpoint says where to go on.
</details>

## Part 1: Kafka → fmt

<details><summary>Steps 1.2-1.5: the code</summary>

```python
events = (
    kafka.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
    .select(
        F.col("m.station_id").cast("long").alias("station_id"),
        F.to_timestamp("m.polled_at").alias("polled_at"),           # event time, not the Kafka timestamp
        F.col("m.num_bikes_available").alias("bikes"),
        F.col("m.num_docks_available").alias("docks"),
        (F.col("m.is_renting") == 1).alias("is_renting"),
    )
)
deduped = events.withWatermark("polled_at", "10 minutes").dropDuplicates(["station_id", "polled_at"])
checked = deduped.join(F.broadcast(info), "station_id", "left").withColumn(
    "reject_reason",
    F.when(F.col("capacity").isNull(), "unknown_station")
    .when((F.col("bikes") < 0) | (F.col("docks") < 0), "negative_value")
    .when(F.col("bikes") > F.col("capacity"), "over_capacity"),
)
valid = checked.filter(F.col("reject_reason").isNull()).drop("capacity", "reject_reason")
rejected = checked.filter(F.col("reject_reason").isNotNull()).select("station_id", "polled_at", "bikes", "docks", "reject_reason")
```
Result: **110 452** rows in `fmt` (287 polls on 16/11, 271 on 17/11); ★ rejected **1 116 / 18 / 14**.
</details>

<details><summary>Q1.1: micro-batches with data</summary>
<!-- answer: written -->

**12.** `maxOffsetsPerTrigger=10000` cuts the 114 000 messages into 11 batches of 10 000 and one of 4 000 (batches 0-11). Batch 12 shows 0 input rows: a "no-data batch" Spark runs because the watermark moved (it lets stateful operators drop old state). Then `availableNow` ends the query.
</details>

<details><summary>Q1.2: why the job stops</summary>
<!-- answer: written -->

**d) `trigger(availableNow=True)`** takes the latest offsets of the topic **when the query starts**, processes everything up to them in micro-batches and stops. With `processingTime="10 seconds"` the query never stops: one micro-batch every 10 s, for ever, waiting for new messages.
</details>

<details><summary>Q1.3: a year without a watermark</summary>
<!-- answer: written -->

**c)** On a stream, `dropDuplicates` keeps every key it has seen in its **state**, because a duplicate may come at any time. The watermark (latest `polled_at` seen − 10 min) lets Spark forget the older keys. Without it: 200 stations × 288 polls a day = 57 600 new keys a day, for ever, until the job runs out of memory.
</details>

<details><summary>Q1.4: one checkpoint per query</summary>
<!-- answer: written -->

**a)** A checkpoint folder is the memory of **one** query: `offsets/` (what each batch reads), `commits/` (what is finished), `state/` (its dedup keys) and the query id. Two queries in the same folder would read and overwrite each other's progress.
</details>

## Part 2: windows and output modes

<details><summary>Steps 2.2 and 2.4: the code</summary>

```python
occupancy = (
    enriched.withWatermark("polled_at", "10 minutes")
    .groupBy("station_id", F.window("polled_at", "1 hour").alias("w"))
    .agg(F.count("*").alias("polls"), F.round(F.avg("fill_rate"), 3).alias("avg_fill_rate"),
         F.min("bikes").alias("min_bikes"), F.sum("is_empty").alias("empty_polls"))
    .select("station_id", F.col("w.start").alias("hour_start"), "polls", "avg_fill_rate", "min_bikes", "empty_polls")
)
rhythm = (   # on a fresh readStream of fmt, filtered and joined as in 2.1
    enriched_all.groupBy(F.hour("polled_at").alias("hour"))
    .agg(F.round(F.avg("is_empty"), 4).alias("empty_share"), F.count("*").alias("polls"))
)
```
Result: **9 190** station-hours, **106 756** polls, last hour written **2026-11-17 22:00**.
</details>

<details><summary>Q2.1: the missing hour</summary>
<!-- answer: written -->

**"23:00"**: the hour 2026-11-17 23:00-24:00. The last hour written is 22:00 and the data ends with the polls of 23:00-23:55: 9 384 − 9 190 = 194 station-hours = one hour of the renting stations.
</details>

<details><summary>Q2.2: why it never comes out</summary>
<!-- answer: written -->

**c)** In `append` mode a window is written once, when it is final: when the **watermark** (latest `polled_at` seen − 10 min) passes its end. To close 23:00-24:00 the stream must see a poll at 00:10 on the 18th or later. None comes, so the window stays open in the state. A newer poll (the next day, the live feed) would close it. A batch job sees the end of its data; a stream never does.
</details>

<details><summary>Q2.3: append without a watermark</summary>
<!-- answer: written -->

**c) it writes nothing, without an error.** Tested with PySpark 4.3.0: the same query without `withWatermark` reads all 110 452 rows of `fmt` and writes 0 rows, with no exception. Without a watermark of its own, no window of this query is ever final, so `append` never emits one.

Why no error? Spark normally **refuses** `append` + a streaming aggregation without a watermark, at `start()`. Here it is fooled by the schema: `schema = spark.read.parquet(FMT_STATUS).schema` copies the schema of `fmt`, and `fmt` was written in Part 1 by a stream that had `withWatermark("polled_at", ...)`. Spark stored a marker on the `polled_at` column (column metadata `spark.watermarkDelayMs`), and the Part 2 stream inherits it. The start-time check sees the marker and accepts the query; but no `withWatermark` runs in this query, so its watermark never moves and no window ever closes: 0 rows. Lesson: a silent 0 is worse than an error, check the output.

★ With a plain schema (for example `"station_id string, polled_at timestamp, ..."` typed by hand), the same query is **refused** at `start()`: `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION ... append ... not supported for streaming aggregations without watermark`.
</details>

<details><summary>Q2.4: busiest empty hour</summary>
<!-- answer: written -->

**9** (09:00, `empty_share` 0.1019): the same hour as Day 1, Part 2.4. Same data, same logic. The morning commute empties the stations of the residential areas.
</details>

<details><summary>Q2.5: complete vs append</summary>
<!-- answer: written -->

**a)** `complete` writes the **whole result table** at every micro-batch and keeps every group in the state (no watermark can drop a group in complete mode). 24 rows (hours of the day): cheap. One row per station and per hour grows by about 200 rows an hour, for ever: every micro-batch would rewrite all of them. For that table use `append` (or `update`) with a watermark.
</details>

## Part 3: state per station

<details><summary>Q3.1: why <code>lag()</code> is refused</summary>
<!-- answer: written -->

**b)** A window function such as `lag()` needs **all** the rows of a partition, sorted. A stream never ends and has no global order, so Spark refuses (`NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING`). Instead we keep, per station, the one value the next row needs (was it empty?): that is the **state**.
</details>

<details><summary>Step 3.2: the code</summary>

```python
        if was_empty is not None and is_empty != was_empty:
            events.append((key[0], polled_at, "became_empty" if is_empty else "no_longer_empty"))
```
Result: **784 / 770** events, as on Day 1 and in the Kafka lab exercise 3.
</details>

<details><summary>Q3.2: no event on the first poll</summary>
<!-- answer: written -->

**a)** The first poll of a station has no previous value (`was_empty is None`). Comparing it with nothing would invent an event ("became empty" for every station empty at 00:00). Day 1's `lag()` gives NULL there: same rule.
</details>

<details><summary>Q3.3: the state after a restart</summary>
<!-- answer: written -->

**c)** At every micro-batch Spark writes the new state of each station into the checkpoint (`_checkpoints/part3_events/state/`, versioned files per batch and per shuffle partition). A restart loads the state of the last committed batch: every station keeps its `was_empty`, no event is lost or invented.
</details>

<details><summary>Q3.4: millions of silent keys</summary>
<!-- answer: written -->

**d) a state timeout**: `GroupStateTimeout.EventTimeTimeout` (with a watermark) or `ProcessingTimeTimeout`. Spark then calls the function for a silent key with `state.hasTimedOut` true, and `state.remove()` drops it. 1 500 stations is tiny; millions of short-lived keys (sessions, devices) need it.
</details>

<details><summary>Q3.5 ★: a late duplicate</summary>
<!-- answer: written -->

**b) yes.** `detect()` sorts only the rows of **one** micro-batch. A retry of an older poll that arrives in a later batch (and is not dropped by the 10-minute watermark) is compared with the **newest** state: it can flip `was_empty` and emit a false pair of events. Fix: keep the last `polled_at` in the state (`"was_empty boolean, last_polled_at timestamp"`) and ignore older rows.
</details>

## Part 4: crash and restart

<details><summary>Steps 4.1-4.3: what you should see</summary>

The commands of Part 4, in this order (from `student/`):

```bash
python reset.py part1
CRASH_AFTER=5 python part1_kafka_to_fmt.py
python check_results.py 1
python part1_kafka_to_fmt.py
python check_results.py 4
```

`CRASH_AFTER=5` stops after batches 0-4 (`fmt rows` about 48 900). The restart prints `batch 5` first, not `batch 0`, and ends with **110 452** rows, no duplicate.
</details>

<details><summary>Q4.1: why the result is exact</summary>
<!-- answer: written -->

**c)** Three pieces together:
- **checkpoint**: `offsets/N` is written **before** batch N runs (which offsets it reads), `commits/N` **after** it finished. A restart re-runs the first batch without a commit, with the **same** offsets, and skips the committed ones;
- **replayable source**: Kafka keeps the messages, so the same offsets can be read again;
- **idempotent sink**: the file sink lists the files of every batch in `_spark_metadata/N`, and a batch id it already wrote is skipped.

Together: every message lands in `fmt` exactly once.
</details>

<details><summary>Step 4.5 ★: the crash before the commit</summary>

```bash
python reset.py part1
CRASH_AFTER=6 python part1_kafka_to_fmt.py
python crash_before_commit.py
python part1_kafka_to_fmt.py
python check_results.py 4
```

After `crash_before_commit.py`, batch 5 has `offsets/5` and `_spark_metadata/5` but no `commits/5`. The restart re-runs batch 5 with the same offsets; the file sink finds batch 5 in its log and writes nothing, so the line shows **`input rows 0`**, and batches 6-12 go on. No duplicate: exactly-once **output**, although the batch was processed twice.
</details>
