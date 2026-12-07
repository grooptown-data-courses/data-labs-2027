# Structured Streaming lab: the bike stations, now as a stream

**Duration:** about 1 hour (Setup done at home) · **Language:** Python (PySpark) · **Team:** alone or in pairs · **Not graded**

**You will be able to:** **read** a Kafka topic as a stream and **parse** it into typed columns (Part 1) · **predict** which event-time windows a watermark closes and what each output mode writes (Part 2) · **keep** per-station state to emit empty-station events (Part 3) · **justify**, after stopping and restarting the query, why checkpoint + replayable source + idempotent sink give the same numbers (Part 4). Checked by `check_results.py` and the exit ticket of the mini-lecture (slide 23).

## The story
Yesterday afternoon you built `raw → fmt → agg` from files, with Spark. This morning the same polls went into Kafka, topic `velib-stations`. Now **Spark reads that topic as a stream** and builds the same layers, *incrementally*, as the messages arrive:

```text
Kafka velib-stations ──► fmt (clean Parquet) ──► agg (hourly windows)         Part 1, Part 2
          └──────────► state per station ──► empty-station events           Part 3
                                    crash + restart, same numbers            Part 4
```

The goal is to get **the same numbers as yesterday, from a stream**. When they match, you have shown that the batch job and the streaming job are the same logic.

## How this lab works (4 commands)
| Command | What it does |
|---|---|
| `python fill_topic.py` | fills the Kafka topics of the lab (once, in Setup; safe to run again) |
| `python partN_….py` | the script of Part N: fill its `None  # TODO` blocks, run it |
| `python check_results.py [N]` | **after every part**: ✓ "Well done" or ✗ + a hint for every step and question, `Part N: x / y done (z%)` and a progress bar. Read-only |
| `python reset.py partN` | start Part N again (deletes what it wrote, never your code). `python catchup.py 2` = Part 1 not done, give me its table |

Your written answers go in **`my_answers.py`** (a letter, a number or a time per question id). The explained answers are in **`ANSWERS.md`**: open one only after you tried.

---

## Setup (at home, before the lab: about 15 minutes)
All commands run in this `student/` folder, in a terminal.

1. **Python 3.11 or newer, then the venv** (before any `pip install`; Ubuntu/WSL: `sudo apt install python3-venv` first):
   ```bash
   python3 --version                                   # 3.11 or newer? (macOS stock python3 is 3.9: brew install python@3.12)
   python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
   python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12'); sys.exit(v < (3, 11))"
   ```
2. **Packages** (PySpark, pandas, pyarrow, the Kafka client; about 450 MB): `pip install -r requirements.txt`. You also need a **JDK 17** (PySpark 4 refuses Java 8-16): `java -version`.
3. **The dataset** (the same zip as yesterday): `python -m zipfile -e velib-lab-data.zip data`
4. **The Kafka broker** of this morning's Kafka lab: `cd ../../kafka-lab-velib-2027 && docker compose up -d && cd -` (then `docker ps` shows `kafka`).
5. **The topics**: `python fill_topic.py`. It creates `velib-stations` and sends the replay of the dataset (570 polls × 200 stations = **114 000 messages**, a few seconds), and creates the empty topic `velib-live` for Part 0. You should see:
   ```text
     ✓ topic velib-live created (Part 0: live_producer.py writes into it)
     ✓ topic velib-stations created (1 partition)
     ✓ 570 polls, 114,000 messages delivered in 2 s; the topic holds 114,000 messages
   Ready: run python check_env.py
   ```
   Already did the Kafka lab exercise 1? It wrote the same messages: `fill_topic.py` says "Nothing to do". The topic holds other messages too (your tests, a word typed in the console producer)? It says so and offers to recreate the topic with the replay only (it asks first).
6. **The check**: `python check_env.py` must end with **`READY. All good, you can start.`** (otherwise it ends with `NOT READY` and exit code 1) (1-2 minutes the first time: Spark downloads its Kafka connector, internet needed). Each `FAIL` line ends with the exact command that fixes it.

<details><summary>Hint: a FAIL line I do not understand</summary>

- `Kafka broker answers  FAIL`: the broker is not running: step 4 (`docker ps` must show `kafka`).
- `topic velib-stations holds the replay  FAIL`: run `python fill_topic.py` (step 5).
- `Java 17 or newer  FAIL`: install Temurin / OpenJDK 17, reopen the terminal.
- Still stuck after 5 minutes: call the teacher.
</details>

Open the **Spark UI** while a part runs: http://localhost:4040 (tab **Structured Streaming**: http://localhost:4040/StreamingQuery/) shows every query and its micro-batches.

---

## Part 0: First look (8 min, `part0_first_look.py`, nothing to code)

> **You will need: a Kafka record in Spark.** `spark.read.format("kafka")` (batch) or `spark.readStream.format("kafka")` (stream), with `.option("kafka.bootstrap.servers", …)` and `.option("subscribe", "<topic>")`, gives one row per message with the columns `key`, `value` (both **binary**), `topic`, `partition`, `offset`, `timestamp` (when the broker received it).
>
> **You will need: where a stream starts.** `.option("startingOffsets", "earliest")` = from the first message of the topic, `"latest"` = only messages produced **after** the query started. It counts only on the first run: after that the **checkpoint** (Part 1) says where to go on.
>
> **You will need: micro-batches and output modes.** A streaming query runs as a series of small batches. `.trigger(processingTime="5 seconds")` = one micro-batch every 5 s, for ever. The **output mode** says what each micro-batch writes of the result table: `update` = only the rows that changed, `complete` = the whole table, `append` = only rows that are final (Part 2).

**Step by step, with two terminals** (both in this folder, venv active: `source .venv/bin/activate`):

| | Terminal 1 | Terminal 2 |
|---|---|---|
| 1 | `python part0_first_look.py` | |
| 2 | **0.1** prints the schema of a Kafka record, `messages in velib-stations : 114000` and 3 messages (key, value as text, offset, timestamp). Read them: Q0.1, Q0.2. | |
| 3 | **Wait** until it prints `Streaming: NOW start the producer …` (about 10 s) | |
| 4 | | `python live_producer.py` → `poll 1/20 … poll 20/20`, one poll (200 messages) every 2 s, about 40 s |
| 5 | Every 5 s a block `Batch: N` with a table `polled_at | count` (only the polls that changed in that micro-batch). Find the `polled_at` that reaches **400**: Q0.3-Q0.5. | `✓ 20 polls, 4,000 messages delivered` |
| 6 | It stops by itself: `micro-batches with data: 9, live messages read: 4000` (the 9 may vary) | |

Then answer **Q0.1-Q0.6** in `my_answers.py` (the questions are written there, and at the bottom of the script), and run `python check_results.py 0`.

<details><summary>Hint: "no message yet after 30 s" / the stream shows nothing</summary>

- Terminal 2 must run `python live_producer.py` **after** terminal 1 printed `Streaming: …`: the stream starts at `latest`, what was sent before is never shown (that is Q0.6).
- Same venv in both terminals? (`source .venv/bin/activate` in the second one too.)
- Missed it? Just run both again: the producer can be run as often as you like.
</details>

**Check** (`python check_results.py 0`):
| Id | What is checked |
|---|---|
| Step 0.1 | the batch read sees the 114 000 messages of `velib-stations` |
| Step 0.2 | the stream read at least one live poll (200 messages) |
| Q0.1-Q0.6 | your answers in `my_answers.py` |

---

## Part 1: Kafka → fmt (17 min, `part1_kafka_to_fmt.py`)
**Goal:** a clean, typed, deduplicated Parquet table of station status, partitioned by day, written by a streaming query that can be stopped and restarted without loss.

> **You will need: event time vs processing time.** `polled_at` (in the message) = when the bikes were counted = **event time**. The Kafka `timestamp` = when the broker received the message = processing time. Every window, watermark and date of this lab uses `polled_at`.
>
> **You will need: watermark.** `df.withWatermark("polled_at", "10 minutes")` tells Spark: "a row whose `polled_at` is older than (the latest `polled_at` seen − 10 min) will not come any more". Spark may then **drop the state** kept for older rows (dedup keys, open windows) and treats such late rows as too late. On a stream, `dropDuplicates([...])` must include the event-time column so the watermark can clean its keys.
>
> **You will need: one reason per row.** Same validation as yesterday: `unknown_station` (no capacity after the left join), `negative_value` (bikes or docks < 0), `over_capacity` (bikes > capacity), tested **in this order** with one `F.when(...).when(...).when(...)` chain: a row gets the first reason that matches.
>
> **You will need: checkpoint.** `.option("checkpointLocation", …)` is the memory of **one** query: `offsets/` (what each micro-batch reads), `commits/` (which micro-batches are finished), `state/` (its dedup keys). A restart reads it and goes on where it stopped. One folder per query, never shared.
>
> **You will need: triggers.** `.trigger(availableNow=True)` = process what is in the topic **now**, in micro-batches, then stop. `.trigger(processingTime="10 seconds")` = a micro-batch every 10 s, for ever.

| Step | What you do | Checked by |
|---|---|---|
| 1.1 | Read the topic as a stream (given: `startingOffsets=earliest`, at most 10 000 messages per micro-batch). | |
| 1.2 | Parse the JSON `value` into typed columns: `station_id` (long), `polled_at` (timestamp), `bikes`, `docks`, `is_renting` (boolean). | Step 1.2: column names and types of `fmt` |
| 1.3 | Deduplicate with a **watermark**. | Step 1.3: no duplicate (station, poll) |
| 1.4 | Stream-static join with the station list; give each bad row one reason; keep the valid rows. | Step 1.4: only valid rows in `fmt` |
| 1.5 | Run: the given query writes `fmt` as Parquet, with a checkpoint. | Step 1.5: **110 452** rows; 287 polls on 2026-11-16 and 271 on 2026-11-17 |
| 1.6 ★ | Write the rejected rows too (a second query). | Step 1.6 ★: **1 116 / 18 / 14** (`unknown_station` / `negative_value` / `over_capacity`) |

Run `python part1_kafka_to_fmt.py`. While a `TODO` is empty, the script stops with `>>> TODO 1.2 is still empty`: fill it, run again. You should see **12 micro-batches** with data (`[fmt] batch 0 … 11`), one batch with 0 input rows, then `fmt rows: 110452`; about 15 seconds. Then answer **Q1.1-Q1.4** and run `python check_results.py 1`.

**Changed your code and the numbers did not change?** The checkpoint remembers that every offset was already read, so the new code reads nothing. Run `python reset.py part1`, then the part again.

<details><summary>Hint 1.2 (first hint)</summary>

`value` is binary JSON text: cast it to string, then `F.from_json(<that column>, MESSAGE_SCHEMA).alias("m")`. Then select the fields of `m` and give them the names of the table above.
</details>
<details><summary>Hint 1.2 (if still stuck after 3 minutes)</summary>

`kafka.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")).select(F.col("m.station_id").cast("long").alias("station_id"), F.to_timestamp("m.polled_at").alias("polled_at"), F.col("m.num_bikes_available").alias("bikes"), …)`; `is_renting` is `1` / `0` in the message: `(F.col("m.is_renting") == 1).alias("is_renting")`.
</details>
<details><summary>Hint 1.3</summary>

`events.withWatermark("polled_at", "10 minutes").dropDuplicates(["station_id", "polled_at"])`.
</details>
<details><summary>Hint 1.4 (first hint)</summary>

A **left** join keeps the unknown stations (their `capacity` is null). Then one `withColumn("reject_reason", F.when(...).when(...).when(...))`: no `.otherwise`, so a valid row gets null.
</details>
<details><summary>Hint 1.4 (if still stuck after 3 minutes)</summary>

`checked = deduped.join(F.broadcast(info), "station_id", "left").withColumn("reject_reason", F.when(F.col("capacity").isNull(), "unknown_station").when((F.col("bikes") < 0) | (F.col("docks") < 0), "negative_value").when(F.col("bikes") > F.col("capacity"), "over_capacity"))`; `valid = checked.filter(F.col("reject_reason").isNull()).drop("capacity", "reject_reason")`.
</details>
<details><summary>Hint 1.6 ★</summary>

Copy the query of 1.5 and change three things: `path` = `FMT_REJECTED`, `checkpointLocation` = `checkpoint("part1_rejected")` (never share a checkpoint), no `partitionBy` and no `repartition`.
</details>

---

## Part 2: Windows and output modes (12 min, `part2_windows.py`)
**Goal:** hourly occupancy per station and the daily rhythm, computed on the *event time* of the polls. It reads the `fmt` table of Part 1 as a stream. **Part 1 not finished?** The script says so and offers `python catchup.py 2` (it writes the reference `fmt` table; your checks of Part 1 then show ↺, not ✓).

> **You will need: event-time windows.** `F.window("polled_at", "1 hour")` used as a key of a `groupBy` puts each row in the hourly bucket of its `polled_at`; the window is a struct with `start` and `end`.
>
> **You will need: output modes, in detail.** `append` writes a window **once**, when it is final: when the watermark has passed its end. `complete` rewrites the **whole** result table at every micro-batch (fine for small tables). `update` writes the rows that changed.
>
> **You will need: the memory sink.** `.format("memory")` keeps the result table in the driver's memory under the query name: `spark.sql("SELECT * FROM rhythm")`. For small tables and tests only.

| Step | What you do | Checked by |
|---|---|---|
| 2.1 | Read `fmt` as a stream, keep renting stations, join the capacity (given). | |
| 2.2 | One row per station and per hour: watermark, `window`, `count` / `avg` / `min` / `sum`; columns `station_id, hour_start, polls, avg_fill_rate, min_bikes, empty_polls`. | Step 2.2: columns |
| 2.3 | Run: the given query writes with output mode `append`. | Step 2.3: **9 190** station-hours, **106 756** polls; last hour written `2026-11-17 22:00` |
| 2.4 | Daily rhythm (24 hours of the day) with output mode `complete` and the memory sink, queried in SQL. | Step 2.4: `empty_share` per hour (busiest **09:00**, 0.1019) |

Yesterday gave 9 384 station-hours: Q2.1-Q2.3 ask why the stream gives fewer. Then **Q2.4-Q2.5**, and `python check_results.py 2`.

<details><summary>Hint 2.2 (first hint)</summary>

The same `groupBy` as yesterday, with `F.window("polled_at", "1 hour")` as one of the keys. Which line must come **before** the `groupBy` so that `append` can ever write a window?
</details>
<details><summary>Hint 2.2 (if still stuck after 3 minutes)</summary>

`enriched.withWatermark("polled_at", "10 minutes").groupBy("station_id", F.window("polled_at", "1 hour").alias("w")).agg(F.count("*").alias("polls"), F.round(F.avg("fill_rate"), 3).alias("avg_fill_rate"), F.min("bikes").alias("min_bikes"), F.sum("is_empty").alias("empty_polls")).select("station_id", F.col("w.start").alias("hour_start"), "polls", "avg_fill_rate", "min_bikes", "empty_polls")`.
</details>
<details><summary>Hint 2.4</summary>

Build a fresh stream as in 2.1 (`readStream` + filter + join + the two `withColumn`), then `groupBy(F.hour("polled_at").alias("hour")).agg(F.round(F.avg("is_empty"), 4).alias("empty_share"), F.count("*").alias("polls"))`. A separate `readStream` keeps the two queries independent (each query reads its source with its own checkpoint).
</details>
<details><summary>Hint Q2.3: try it</summary>

Comment out the `withWatermark(...)` part of 2.2, `python reset.py part2`, run the part, read the `station-hours written` line. Put the watermark back, `python reset.py part2`, run again.
If you typed the schema of `fmt` by hand instead of copying it with `spark.read.parquet(...).schema`, the result is not the same: read the ★ line of Q2.3 in `ANSWERS.md` after answering.
</details>

---

## Part 3: Empty-station events with state (15 min, `part3_empty_events_state.py`)
**Goal:** the Kafka-lab exercise 3 ("became empty / no longer empty"), as a Spark streaming job that **remembers one value per station**. It reads Kafka directly (through the given `clean_stream.py`), not Parts 1-2.

> **You will need: state.** Window functions such as `lag()` need all the rows of a partition, sorted: impossible on a stream that never ends (3.1 shows the error). Instead, `groupBy(key).applyInPandasWithState(func, …)` calls `func(key, batches, state)` once per key and per micro-batch, with the **new** rows of that key and the **state** left by the previous micro-batch: `state.exists`, `state.get` (a tuple), `state.update((value,))`. The state is saved in the checkpoint at every micro-batch. Keys that stop sending can be removed with a **timeout** (`GroupStateTimeout`).

| Step | What you do | Checked by |
|---|---|---|
| 3.1 | Try `lag()` on a stream (given) and read the error. | Step 3.1: the error was raised |
| 3.2 | Complete `detect()`: compare the new state with the previous one and create an event. | |
| 3.3 | Run: the given stateful query writes the events. | Step 3.3: **784 / 770** events (`became_empty` / `no_longer_empty`), the same as yesterday and as the Kafka lab exercise 3 |

Then **Q3.1-Q3.4** (★ Q3.5) and `python check_results.py 3`.

<details><summary>Hint 3.2 (first hint)</summary>

It is the same test as the Kafka-lab exercise 3, written in pandas. Why must the first poll of a station never create an event?
</details>
<details><summary>Hint 3.2 (if still stuck after 3 minutes)</summary>

Two conditions, `was_empty is not None` and `is_empty != was_empty`; the event name depends on `is_empty`: `events.append((key[0], polled_at, "became_empty" if is_empty else "no_longer_empty"))`. `key` is a tuple (the grouping columns).
</details>

---

## Part 4: Stop it, restart it (5 min, no new file)
A streaming job must survive a crash. Run, in this order:
```bash
python reset.py part1
CRASH_AFTER=5 python part1_kafka_to_fmt.py     # Step 4.1: stops after 5 micro-batches (simulated crash). Windows PowerShell: $env:CRASH_AFTER=5 then the command, then Remove-Item Env:CRASH_AFTER
python check_results.py 1                      # Part 1: ✗ fmt rows (only part of the data is there): expected
python part1_kafka_to_fmt.py                   # Step 4.2: the restart prints "batch 5" first, not "batch 0"
python check_results.py 4                      # Step 4.3: exact rows, no duplicate
```
Look inside `data/stream/_checkpoints/part1_fmt/`: `offsets/`, `commits/`, `state/`. **Q4.1: why is the result exact, with no loss and no duplicate?** (Red `ERROR ShuffleBlockFetcherIterator` lines at the simulated crash are expected: the query was stopped in the middle of a batch.)

**★ The worst case of the slides (Step 4.5 ★, 2 min).** `CRASH_AFTER` is a clean stop: Spark had committed the last batch. The slides draw a nastier crash: the files of a batch are already in `fmt`, but its `commits/` file was never written. Build that state on purpose, then restart:
```bash
python reset.py part1
CRASH_AFTER=6 python part1_kafka_to_fmt.py     # batches 0-5 done, batch 6 only planned
python crash_before_commit.py                  # last committed batch N (5): keeps offsets/N and its files, deletes commits/N
python part1_kafka_to_fmt.py                   # look at the line of batch N: how many input rows, and why?
python check_results.py 4                      # Step 4.5 ★ and Step 4.3: still exact
```

<details><summary>Hint Q4.1</summary>

Three pieces work together: what the checkpoint records **before** and **after** each batch, what Kafka keeps, and what the file sink writes in `_spark_metadata/`.
</details>

---

## When you are done
`python check_results.py` (all parts) should end with `Whole lab ████████████████████████ 100%`. Compare your reasoning with `ANSWERS.md`, then try the ★ steps.

## Cheat sheet
```python
spark.readStream.format("kafka").option("kafka.bootstrap.servers", ...).option("subscribe", topic).load()   # key, value (binary), topic, partition, offset, timestamp
F.from_json(F.col("value").cast("string"), schema)            df.withWatermark("event_time", "10 minutes")
df.dropDuplicates(["id", "event_time"])                        df.groupBy(F.window("event_time", "1 hour"), "k").agg(...)
df.writeStream.format("parquet" | "console" | "memory").outputMode("append" | "update" | "complete")
     .option("path", ...).option("checkpointLocation", ...).trigger(availableNow=True | processingTime="5 seconds").start()
```

## If something goes wrong
- `Java gateway process exited` / `JAVA_HOME`: Java missing or too old (`check_env.py` tells you).
- `Failed to find data source: kafka` or a long download error: the connector could not be downloaded (internet / proxy). Tell the teacher: there is an offline folder of jars (`VELIB_KAFKA_JARS`).
- `No Kafka broker at 127.0.0.1:9092`, `Connection refused ... 9092` or `Timed out waiting for a node assignment`: the broker is not running (Setup step 4).
- `UnknownTopicOrPartitionException` or `check_env.py` says the topic is missing: `python fill_topic.py`.
- One line `%4|… Coordinator load in progress: retrying` from `fill_topic.py` on a broker started seconds before: harmless.
- An error that mentions the checkpoint or the state after you changed your query, **or the same numbers as before after a fix**: `python reset.py part1|part2|part3` (a checkpoint belongs to one query definition, and remembers what it has already read).
- `UNABLE_TO_INFER_SCHEMA` or `PATH_NOT_FOUND` for `fmt`: you deleted the output folder but not its checkpoint (`python reset.py part1`, run Part 1 again).
- **Fewer station-hours than 9 190 in Part 2** after you got the `fmt` folder from someone else (a zip, `cp` without `-p`, a shared drive): the stream reads the files of a folder in the order of their modification time, so a copy that changed that order makes recent polls arrive first and the watermark drops the older ones as late. Do not copy `fmt` by hand: run Part 1, or `python catchup.py 2`.
- `FileNotFoundException: File file:/…/part-….parquet does not exist` when you read an output folder that was **copied or moved**: its `_spark_metadata` folder lists the files with their old absolute paths. Delete `_spark_metadata` in the copy (only in the copy), or run the part again where you are.
- `check_results.py` shows a date of today in `fmt`: you used the Kafka `timestamp` column instead of `polled_at` (step 1.2).
- `python: command not found` (macOS, Ubuntu/WSL): use `python3`, or activate the virtual environment first.
- `Python worker failed` or `No module named pandas` in Part 3: the Python used by `pip` and by `python` differ (`python -m pip install -r requirements.txt`).
- Out of memory: close other applications, `python reset.py`, run again.
