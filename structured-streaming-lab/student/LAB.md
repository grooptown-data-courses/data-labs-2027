# Structured Streaming lab — the bike stations, now as a stream

**Duration:** about 1 hour · **Language:** Python (PySpark) · **Team:** alone or in pairs · **Not graded**

**You will be able to:** **read** a Kafka topic as a stream and **parse** it into typed columns (Part 1) · **predict** which event-time windows a watermark closes and what each output mode writes (Part 2) · **keep** per-station state to emit empty-station events (Part 3) · **justify**, after stopping and restarting the query, why checkpoint + replayable source + idempotent sink give the same numbers (Part 4). Checked by `check_results.py` and the exit ticket of the mini-lecture (slide 23) (mapping to activities and checks: `review/05-alignment-map.md`).

## The story
Yesterday afternoon you built `raw → fmt → agg` from files, with Spark. This morning you sent the same polls into Kafka, topic `velib-stations`. Now **Spark reads that topic as a stream** and builds the same layers, *incrementally*, as the messages arrive:

```text
Kafka velib-stations ──► fmt (clean Parquet) ──► agg (hourly windows)         Part 1, Part 2
          └──────────► state per station ──► empty-station events           Part 3
```

The goal is to get **the same numbers as yesterday from a stream**. When they match, you have shown that the batch job and the streaming job are the same logic.

## Setup (done before the lab: pre-flight)
Needs **Python 3.11 or newer** (3.12 recommended; on Python 3.9 or 3.10 pip would install an older PySpark 4.0/4.2, not tested, so recreate the venv with `python3.12`), a JDK 17 (PySpark 4 refuses Java 8-16), this morning's Kafka broker (`docker compose up -d` in the Kafka lab folder), yesterday's dataset, and an internet connection for the **first** run (Spark downloads the Kafka connector, about 1 minute). Check with `python3 --version`: on macOS the stock `python3` is 3.9; install a newer Python with Homebrew (`brew install python@3.12`) or python.org and create the venv with `python3.12 -m venv .venv`.

**Python first**: check the version and create the venv *before* any `pip install` (Ubuntu/WSL: `sudo apt install python3-venv` first):
```bash
python3 --version                                   # must print 3.11 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12'); sys.exit(v < (3, 11))"
pip install -r requirements.txt        # pyspark + pandas + pyarrow (about 450 MB: do it at home, not at 10:50)
python -m zipfile -e velib-lab-data.zip data    # same zip as yesterday; works without the unzip tool (skip if ./data/raw already exists)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --partitions 1 --replication-factor 1 --topic velib-live
python check_env.py                    # must end with "All good"
```
Topic `velib-stations` must hold **only** the 114 000 messages of the replay (Kafka lab, "Before the break"). Your own exercise-1 polls or a word typed in the console producer change every number below: `check_env.py` tells you, and the fix is to recreate the topic and replay it. Stuck for more than 5 minutes? Call the teacher.

Each part is a file cut into steps with `# %%` markers. Replace each `None  # TODO` with your code. **After each part run `python check_results.py`.** If a part goes wrong: `python reset.py` wipes what the lab wrote (never the Kafka topic).
Open the **Spark UI** (http://localhost:4040): the tab **Structured Streaming** shows every query and its micro-batches.

---

## Part 0 — First look (8 min, `part0_first_look.py`)
Run the script, read the output and answer the three questions in the file. Nothing to code.
- 0.1 reads the topic as a **batch** (`spark.read`): the columns of a Kafka record, 114 000 messages.
- 0.2 reads another topic as a **stream** (`spark.readStream`). In a second terminal, start the producer given at the top of the file, and watch micro-batches arrive every 5 seconds.

## Part 1 — Kafka → fmt (17 min, `part1_kafka_to_fmt.py`)
**Goal:** a clean, typed, deduplicated Parquet table of station status, partitioned by day, written by a streaming query that can be stopped and restarted without loss.

| Step | What you do | Checkpoint |
|---|---|---|
| 1.1 | Read the topic as a stream (given). | |
| 1.2 | Parse the JSON `value` into typed columns. | |
| 1.3 | Deduplicate with a **watermark**. | |
| 1.4 | Stream–static join with the station list; give each bad row one reason (same order as yesterday). | |
| 1.5 | Write `fmt` as Parquet, with a checkpoint. | **110 452** rows; 287 polls on 2026-11-16 and 271 on 2026-11-17 |
| 1.6 ★ | Write the rejected rows too (a second query). | **1 116 / 18 / 14** rows (`unknown_station` / `negative_value` / `over_capacity`) |

You should see **12 micro-batches** of at most 10 000 messages (114 000 messages), then one empty batch, then the query stops (`availableNow`). The whole run takes about 15 seconds.

**Changed your code and the numbers did not change?** The checkpoint remembers that every offset was already read, so the new code reads nothing. Run `python reset.py part1` (or `part2`, `part3`), then run the part again.

<details><summary>Hints (open only if you are stuck)</summary>

- 1.2: `F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")`, then select `m.*` fields. `station_id` is text in the message: `.cast("long")`. `F.to_timestamp("m.polled_at")`. `is_renting` is `1`/`0`: compare `== 1`.
- 1.3: `events.withWatermark("polled_at", "10 minutes").dropDuplicates(["station_id", "polled_at"])`.
- 1.4: same `F.when(...).when(...)` chain as yesterday, in the same order; `valid = checked.filter(F.col("reject_reason").isNull()).drop(...)`.
- 1.6: copy the query of 1.5; change `path`, `checkpointLocation` (`checkpoint("part1_rejected")`, never share a checkpoint between queries), remove `partitionBy` and `repartition`.
</details>

**Think about it:** the dedup state is cleaned by the watermark. What would happen to the memory of a query that runs for a year without a watermark?

## Part 2 — Windows and output modes (12 min, `part2_windows.py`)
**Goal:** hourly occupancy per station and the daily rhythm, computed on the *event time* of the polls. (Needs Part 1.)

| Step | What you do | Checkpoint |
|---|---|---|
| 2.1 | Read `fmt` as a stream, keep renting stations, join the capacity (given). | |
| 2.2 | One row per station and per hour: `window`, watermark, `count`/`avg`/`min`/`sum`. | |
| 2.3 | Write with output mode `append`. | **9 190** station-hours, **106 756** polls; last hour written `2026-11-17 22:00` |
| 2.4 | Daily rhythm with output mode `complete` and the memory sink, queried in SQL. | busiest empty hour **09:00** (10.19%) |

Yesterday gave 9 384 station-hours. Question 1 in the file asks why the stream gives fewer.

<details><summary>Hints</summary>

- 2.2 (first hint): the same `groupBy` as yesterday, with `F.window("polled_at", "1 hour")` as one of the keys. Which line must come **before** the `groupBy` so that `append` can ever write a window?
- 2.2 (second hint, if still stuck after 3 minutes): `enriched.withWatermark("polled_at", "10 minutes").groupBy("station_id", F.window("polled_at", "1 hour").alias("w")).agg(...)`; the window start is `w.start`.
- 2.4: `groupBy(F.hour("polled_at").alias("hour")).agg(F.round(F.avg("is_empty"), 4).alias("empty_share"), F.count("*").alias("polls"))`. Build a fresh stream as in 2.1 (`readStream` + filter + join) for this query. Spark would let you start a second query on the same `enriched` DataFrame, but each query reads its source again on its own, with its own checkpoint: a separate `readStream` makes that visible and keeps the two queries independent.
</details>

## Part 3 — Empty-station events with state (15 min, `part3_empty_events_state.py`)
**Goal:** the Kafka-lab exercise 3 ("became empty / no longer empty"), as a Spark streaming job that **remembers one value per station**.

| Step | What you do | Checkpoint |
|---|---|---|
| 3.1 | Try `lag()` on a stream (given) and read the error. | an error message |
| 3.2 | Complete `detect()`: compare the new state with the previous one and create an event. | |
| 3.3 | Run the stateful query (given) and write the events. | **784 / 770** events (`became_empty` / `no_longer_empty`), the same as yesterday and as this morning's Kafka exercise 3 (784 / 770) |
| 3.4 ★ | A late duplicate: can it create a wrong event? | |

<details><summary>Hints</summary>

- 3.2 (first hint): it is the same test as the Kafka-lab exercise 3, written in pandas. Why must the first poll of a station never create an event?
- 3.2 (second hint, if still stuck after 3 minutes): two conditions, `was_empty is not None` and `is_empty != was_empty`; the event name depends on `is_empty`.
- `key` is a tuple (the grouping columns), `batches` is an iterator of pandas DataFrames, `state.get` is a tuple (one value per field of the state schema).
</details>

## Part 4 — Stop it, restart it (5 min, no new file)
A streaming job must survive a crash. The **checkpoint** folder remembers the offsets already processed (and the state).
```bash
python reset.py part1
CRASH_AFTER=5 python part1_kafka_to_fmt.py     # a stop after 5 micro-batches (simulated crash). Linux/macOS; Windows PowerShell: $env:CRASH_AFTER=5
python check_results.py                        # Part 1: FAIL, only part of the data is there
python part1_kafka_to_fmt.py                   # restart: it resumes where it stopped (batch 5), not at 0
python check_results.py                        # Part 1: OK, exactly the right number of rows
```
Look inside `data/stream/_checkpoints/part1_fmt/`: `offsets/` (what each batch is going to read), `commits/` (what is finished), `state/` (the dedup keys). **Why is the result exact, with no loss and no duplicates?** (Red `ERROR ShuffleBlockFetcherIterator` lines at the simulated crash are expected: the query was stopped in the middle of a batch.)

**★ The worst case of the slides (2 min, optional).** `CRASH_AFTER` is a clean stop: Spark had committed the last batch. The slides draw a nastier crash: the files of a batch are already in `fmt`, but its `commits/` file was never written. Build that state on purpose, then restart:
```bash
python reset.py part1
CRASH_AFTER=6 python part1_kafka_to_fmt.py     # batches 0-5 done, batch 6 only planned
python crash_before_commit.py                  # last committed batch N (5): keeps offsets/N and its files, deletes commits/N
python part1_kafka_to_fmt.py                   # look at the line of batch N: how many input rows, and why?
python check_results.py                        # Part 1: OK, no duplicate
```

---

## Cheat sheet
```python
spark.readStream.format("kafka").option("kafka.bootstrap.servers", ...).option("subscribe", topic).load()   # key, value (binary), topic, partition, offset, timestamp
F.from_json(F.col("value").cast("string"), schema)            df.withWatermark("event_time", "10 minutes")
df.dropDuplicates(["id", "event_time"])                        df.groupBy(F.window("event_time", "1 hour"), "k").agg(...)
df.writeStream.format("parquet" | "console" | "memory").outputMode("append" | "update" | "complete")
     .option("path", ...).option("checkpointLocation", ...).trigger(availableNow=True | processingTime="5 seconds").start()
```
**Output modes:** `append` = each result row is written once, when it is final (needs a watermark for aggregations) · `update` = only the rows that changed · `complete` = the whole result table every time.
**Triggers:** `availableNow=True` = process what is there, then stop · `processingTime="5 seconds"` = a micro-batch every 5 s, forever.

## If something goes wrong
- `Java gateway process exited` / `JAVA_HOME`: Java missing or too old (`check_env.py` tells you).
- `Failed to find data source: kafka` or a long download error: the connector could not be downloaded (internet / proxy). Tell the teacher: there is an offline folder of jars (`VELIB_KAFKA_JARS`).
- `Connection refused ... 9092` or `Timed out waiting for a node assignment`: the Kafka broker is not running (`docker compose up -d`).
- `UnknownTopicOrPartitionException`: the topic does not exist (see the setup commands).
- An error that mentions the checkpoint or the state after you changed your query, **or the same numbers as before after a fix**: `python reset.py part1|part2|part3` (a checkpoint belongs to one query definition, and remembers what it has already read).
- `UNABLE_TO_INFER_SCHEMA` or `PATH_NOT_FOUND` for `fmt`: you deleted the output folder but not its checkpoint (`python reset.py part1`, run Part 1 again), or Part 1 has not run yet (Part 2 reads its output).
- **Fewer station-hours than 9 190 in Part 2** after you got the `fmt` folder from someone else (a zip, `cp` without `-p`, a drag-and-drop, a shared drive): the stream reads the files of a folder in the order of their modification time, so a copy that changed that order makes recent polls arrive first and the watermark can drop the older ones as late (Spark only guarantees to keep rows within the 10-minute threshold; older rows may or may not be counted; a copy in reverse order gave 3 104). Do not copy `fmt` by hand: run Part 1 yourself, or ask the teacher for the rescue state (`jump.py streaming S2`, it keeps the file times).
- `FileNotFoundException: File file:/…/part-….parquet does not exist` (or `Unable to infer schema for Parquet`) when you read an output folder that was **copied or moved** (another machine, another folder): its `_spark_metadata` folder lists the files with their old absolute paths. Delete `_spark_metadata` in the copy (only in the copy), or run the part again where you are.
- `check_results.py` shows a date of today in `fmt`: you used the Kafka `timestamp` column instead of `polled_at` (step 1.2).
- `python: command not found` (macOS, Ubuntu/WSL): use `python3`, or activate the virtual environment first.
- `TypeError: 'float' object cannot be interpreted as an integer` in Part 3 with PySpark 3.5: pandas/pyarrow too recent for it (`check_env.py` warns). Use PySpark 4 (`requirements.txt`) or `pip install pyspark==3.5.10 pandas==2.1.4 pyarrow==14.0.2 'numpy<2'`.
- `Python worker failed` or `No module named pandas` in Part 3: the Python used by `pip` and by `python` differ (`python -m pip install -r requirements.txt`).
- Out of memory: close other applications, `python reset.py`, run again.
