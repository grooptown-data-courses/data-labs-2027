# PySpark lab — bike stations, from raw files to answers

**Duration:** about 2 h (with a break) · **Language:** Python (PySpark) · **Team:** alone or in pairs · **Not graded**

**You will be able to:** **write** a raw → fmt step (read JSON with a schema, explode, deduplicate, write partitioned Parquet; Part 1) · **answer** business questions with joins and aggregations, in the DataFrame API and in SQL (Part 2) · **detect** state changes with window functions (`lag`) on files (Part 3) · **find** the shuffles and stages of a job in `explain()` and the Spark UI, and **decide** when to cache (Part 4). Checked by `check_results.py` and the exit ticket of the course (mapping to activities and checks: `review/05-alignment-map.md`).

## The story
A city bike-sharing operator polls its stations every 5 minutes. Each poll is one JSON file: for each station, how many bikes and free docks are there? Two days of polls have landed in a folder. Your job is to build a small data platform from it **with Spark**, exactly the layers you saw this morning:

```text
raw (JSON files, as received)  ──►  fmt (clean Parquet)  ──►  agg (answers for the operator)
        Part 1                             Part 1                      Parts 2 and 3
```

The operator wants to know: **which stations are empty most often, at what time of day, for how long, and where did our data go?** Tomorrow morning you will answer the same questions *live*, on a stream of the same data, with Kafka.

The station list and the starting state are **real** (Paris Vélib' Métropole open data, © Smovengo / Syndicat Autolib' Vélib' Métropole, ODbL licence). The two days of history are **simulated** and contain the mess you meet in real life: a retry that duplicated polls, truncated files, impossible values, a hole in the feed, a station list that does not match.

## Setup (10 min, do it now: **before the lab day if you can**, PySpark is a ~400 MB download)
You need **Python 3.11 or newer** (3.12 recommended; stuck on Python 3.9 or 3.10: use the PySpark 3.5 fallback of the Troubleshooting section), a Java JDK 17 and PySpark (`check_env.py` tells you if a version is too old). Check with `python3 --version`: on macOS the stock `python3` is 3.9; install a newer Python with Homebrew (`brew install python@3.12`) or python.org and create the venv with `python3.12 -m venv .venv`.
If your kit already contains a `data/raw/` folder, skip the `unzip` line. Otherwise put `velib-lab-data.zip` (given by the teacher with this folder) **in this folder** (next to `LAB.md`). Then, in a terminal opened in this folder:

**Python first**: check the version and create the venv *before* any `pip install` (activate the venv in EVERY new terminal):
```bash
python3 --version                                   # must print 3.11 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12, or see Troubleshooting for the 3.9/3.10 fallback'); sys.exit(v < (3, 11))"
python -m pip install -r requirements.txt   # pyspark, pandas, pyarrow (several minutes on a slow network)
unzip -q velib-lab-data.zip -d data    # 573 JSON files   (Windows, no unzip: mkdir data, then tar -xf velib-lab-data.zip -C data)
python check_env.py                    # must end with "All good"
```
Inside the venv, `python` and `pip` are the right ones. Without a venv, Ubuntu/WSL and Homebrew Python refuse `pip install`
(`externally-managed-environment`) and Ubuntu has no `python` command (only `python3`).
If `check_env.py` fails, read the `FAIL` line, fix it, run it again. Stuck for more than 5 minutes: call the teacher.

You work in the `.py` files of this folder. Each file is cut into steps with `# %%` markers: run the whole file (`python part1_raw_to_fmt.py`) or, if your editor supports it (VS Code, PyCharm), run it cell by cell. Replace each `None  # TODO` with your code. **After each part, run `python check_results.py`**: it tells you what is right and what is not.

Open the **Spark UI** (http://localhost:4040) whenever a script is running: it shows what Spark really does.

---

## Part 0 — First look (10 min, `part0_first_look.py`)
Run the script, read the output, answer the three questions written in the file. Nothing to code.
You will see that one raw file is *one row containing an array of 200 stations* and that Spark did no work until the first `count()`.

## Part 1 — raw → fmt (45 min, `part1_raw_to_fmt.py`)
**Goal:** a clean, typed, deduplicated Parquet table of station status, partitioned by day, plus a table of rejected rows.

| Step | What you do | Checkpoint |
|---|---|---|
| 1.1 | Let Spark infer the schema of all raw files. Observe. | a surprising extra column |
| 1.2 | Read with the given schema. Find the unreadable files. | **572 files** read, **2 unreadable** |
| 1.3 | `explode` the array of stations, rename, cast, build booleans and timestamps. | **114,000** rows |
| 1.4 | Remove duplicates. A poll of a station is identified by …? | **2,400** duplicates removed |
| 1.5 | Write the station reference data to `fmt` (given). | |
| 1.6 | Join with the reference data and give each bad row **one** reason, in this order: `unknown_station`, `negative_value`, `over_capacity`. | **1,116 / 18 / 14** rows |
| 1.6b | No row of the dataset breaks two rules: run your rules on 3 hand-made rows (given), then with the first two rules swapped. Which row changes reason? | row 1 changes |
| 1.7 | Write the valid rows as Parquet, partitioned by `date`. | **110,452** rows; 287 polls on 2026-11-16, 271 on 2026-11-17 |

<details><summary>Hints (open only if you are stuck)</summary>

- 1.2: `raw.select("source_file").distinct().count()`; unreadable = `F.col("_corrupt_record").isNotNull()`.
- 1.3: `F.col("s.num_bikes_available").alias("bikes")`; a boolean is `(F.col("s.is_renting") == 1).alias("is_renting")`; a timestamp from epoch seconds is `F.timestamp_seconds(...).alias(...)`. **Name every new column with `.alias`**: without it Spark calls it `(s.is_renting = 1)` and Part 2 cannot find `is_renting`.
- 1.4: `status.dropDuplicates([...])` with the two columns that identify a poll of a station.
- 1.6: `F.when(cond1, "reason1").when(cond2, "reason2")...` — conditions are evaluated in order. A left join leaves `capacity` null for unknown stations.
- 1.6b: `swapped` is your `reason` with the first two `.when(...)` exchanged. Think about who fixes each kind of error: a station missing from the reference data is fixed by another team than a broken sensor.
- 1.7: `.withColumn("date", F.to_date("polled_at"))`, then `.write.mode("overwrite").partitionBy("date").parquet(FMT_STATUS)`.
</details>

**Think about it:** why do we *keep* rejected rows instead of dropping them? Why is `raw` never modified?

## Part 2 — fmt → agg (25 min, `part2_fmt_to_agg.py`)
**Goal:** answer the operator's questions with joins and aggregations, then write the same question in SQL.

| Step | What you do | Checkpoint |
|---|---|---|
| 2.1 | Join status with station names and capacities; keep **renting** stations only; add `hour`, `fill_rate`, `is_empty`. | **109,083** rows |
| 2.2 | Hourly occupancy per station and day, written to `agg`. | **9,384** rows |
| 2.3 | The 10 stations empty most often. | #1: **Victor Cousin - Cujas**, 22.94% of polls |
| 2.4 | For each hour of the day: average fill rate, share of empty and of full stations. | busiest empty hour: **hour 9** (10.2%) |
| 2.5 | Rewrite 2.3 in SQL on a temp view. | `True` printed |

<details><summary>Hints</summary>

- 2.1: `status.join(F.broadcast(info), "station_id")` — the reference table is tiny, so each executor gets a full copy: no shuffle for the join.
- 2.2/2.3/2.4: `groupBy(...).agg(F.count("*").alias("polls"), F.round(F.avg(...), 3).alias(...))`.
- 2.5: `SELECT ... FROM enriched GROUP BY ... ORDER BY ... LIMIT 10`.
</details>

## Part 3 — Empty-station events (30 min, `part3_empty_events.py`)
This is the **batch version of tomorrow's Kafka lab**: Kafka lab script 2 (*what changed?*) and script 3 (*became empty / no longer empty*), but on files with window functions.

| Step | What you do | Checkpoint |
|---|---|---|
| 3.1 | `lag()` over each station ordered by time: the previous number of bikes. | **108,886** rows |
| 3.2 | Keep the polls where the number of bikes changed. | **24,268** changes |
| 3.3 | Label `became_empty` / `no_longer_empty`; write to `agg`. | **784 / 770** events |
| 3.4 ★ | How long does a station stay empty? (`lead()`) | **768** periods, average **34.6** min |
| 3.5 | Find the holes in the feed (a poll every 5 min…). | **3** holes: ≈ 10, 85 and ≈ 10 minutes (polls are not exactly 5 min apart) |
| 3.6 ★ | A truck rebalances the stations once a day: at what time? | one time of day stands out |

<details><summary>Hints</summary>

- 3.1: `F.lag("bikes").over(Window.partitionBy("station_id").orderBy("polled_at"))`, then `.filter(prev_bikes is not null)`.
- 3.3: `F.when((prev > 0) & (bikes == 0), "became_empty").when((prev == 0) & (bikes > 0), "no_longer_empty")`, then filter out the nulls.
- 3.4: on the events table, `lead("event")` and `lead("polled_at")` over the same window; keep `became_empty` followed by `no_longer_empty`; difference of two timestamps cast to `long` is in seconds.
- 3.5: one row per distinct `polled_at`; the window has no `partitionBy`: Spark warns you, read the warning.
</details>

## Part 4 — What did Spark just do? (10 min, `part4_understand.py`)
Run it, look at the plan and at the Spark UI, answer the four questions in the file: shuffle (`Exchange`), partitions and tasks, caching. ★ Optional Q5 (end of the file, ≈ 20 s more): a case where caching *does* pay, three questions asked on the same costly DataFrame.

## Part 5 — Stretch (if you are done, `part5_stretch.py`)
Three open questions: Parquet vs JSON, a Python UDF (user-defined function) vs a built-in function, and a one-hour tumbling window (tomorrow's streaming).

---

## Cheat sheet
```python
df.select("a", F.col("b").alias("c"))         # columns          df.filter(F.col("a") > 0)         # rows
df.withColumn("x", expr)                      # add/replace      df.dropDuplicates(["a", "b"])
df.groupBy("k").agg(F.count("*"), F.avg("v")) # aggregate        df.orderBy(F.desc("v"), "k")
a.join(F.broadcast(b), "key", "left")         # join             F.explode("array_col")           # one row per element
F.when(cond, "x").when(cond2, "y")            # if / elif        F.lag("v").over(Window.partitionBy("k").orderBy("t"))
df.write.mode("overwrite").partitionBy("d").parquet(path)        df.explain()                       # the plan
df.createOrReplaceTempView("t"); spark.sql("SELECT ... FROM t")  # SQL on a DataFrame
```
Transformations (`select`, `filter`, `join`, `groupBy`...) are **lazy**; actions (`count`, `show`, `collect`, `write`) **run a job**.

## If something goes wrong
- `Java gateway process exited` / `JAVA_HOME`: Java is missing or too old (`check_env.py` tells you).
- `PATH_NOT_FOUND` on `data/raw` (or `check_env.py` finds 0 JSON files): unzip the dataset inside this folder, so that `data/raw/` sits next to `LAB.md`.
- `Python worker failed`, Python version mismatch: use the same Python for `pip` and `python` (`python -m pip install pyspark`).
- Windows: errors mentioning `winutils` or `HADOOP_HOME` when *writing* Parquet: tell the teacher.
- The Spark UI is on **4041** (or 4042…) instead of 4040: another script is still running (Part 0 and Part 4 wait for Enter). Press Enter there, or open the port printed at the start of your script.
- A huge one-line `{"ts": ..., "level": "ERROR", ...}` message before the traceback: that is Spark 4 logging your error. Read the **last lines** of the traceback: `[ERROR_CLASS] Cannot resolve ...` says what is wrong.
- `python check_results.py` shows `SKIP` lines: those parts were not written yet (or your script stopped before its `write`). It only says *All N checks passed so far* about what it could check.
- `check_env.py` says your Java is older than 17 or your Python older than 3.11 and you cannot upgrade: install the older Spark line instead, `python -m pip install "pyspark==3.5.*" "pandas>=2.2,<3" "pyarrow>=18"` (works with Java 8/11/17 and Python 3.9+; tested with Python 3.9, 3.10 and 3.11 and Java 11), then run `check_env.py` again.
- `externally-managed-environment` when you run `pip install`: you are not in the venv. Run `source .venv/bin/activate` (Windows: `.venv\Scripts\Activate.ps1`) and try again.
- Out of memory (`java.lang.OutOfMemoryError` or the machine swapping): make sure only one lab script runs at a time (a script still waiting for Enter keeps its Spark driver alive: press Enter or Ctrl+C there), close other heavy apps, and end each script with `spark.stop()`. Closing a Spark UI browser tab frees nothing in Spark. Still failing: tell the teacher.
