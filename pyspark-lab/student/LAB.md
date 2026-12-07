# PySpark lab — bike stations, from raw files to answers

**Duration:** about 2 h (with a break) · **Language:** Python (PySpark) · **Team:** alone or in pairs · **Not graded**

**You will be able to:** **write** a raw → fmt step (read JSON with a schema, explode, deduplicate, write partitioned Parquet; Part 1) · **answer** business questions with joins and aggregations, in the DataFrame API and in SQL (Part 2) · **detect** state changes with window functions (`lag`) on files (Part 3) · **find** the shuffles and stages of a job in `explain()` and the Spark UI, and **decide** when to cache (Part 4). Every step and every question is checked by `check_results.py` (✓ / ✗, a hint, a % per part), then by the exit ticket of the course (mapping to activities and checks: `review/05-alignment-map.md`).

## The story
A city bike-sharing operator polls its stations every 5 minutes. Each poll is one JSON file: for each station, how many bikes and free docks are there? Two days of polls have landed in a folder. Your job is to build a small data platform from it **with Spark**, exactly the layers you saw this morning:

```text
raw (JSON files, as received)  ──►  fmt (clean Parquet)  ──►  agg (answers for the operator)
        Part 1                             Part 1                      Parts 2 and 3
```

The operator wants to know: **which stations are empty most often, at what time of day, for how long, and where did our data go?** Tomorrow morning you will answer the same questions *live*, on a stream of the same data, with Kafka.

The station list and the starting state are **real** (Paris Vélib' Métropole open data, © Smovengo / Syndicat Autolib' Vélib' Métropole, ODbL licence). The two days of history are **simulated** and contain the mess you meet in real life: a retry that duplicated polls, truncated files, impossible values, a hole in the feed, a station list that does not match.

## Setup (10 min, do it now: **before the lab day if you can**, the download is 400–650 MB)
Pick **one** route, in this order. All three run the same files and the same checks; only the way you start a script changes.

| Route | You need | Start a script with |
|---|---|---|
| **A. Docker (recommended)** | Docker Desktop (macOS, Windows) or Docker Engine (Linux, the 3IL VM) | `docker compose run --rm --service-ports lab python part1_raw_to_fmt.py` |
| B. Local Python | Python 3.11+ **and Java 17+** | `python part1_raw_to_fmt.py` (in the venv) |
| C. Google Colab (last resort) | a Google account | a cell of `colab.ipynb` |

If your kit already contains a `data/raw/` folder, skip the unzip line. Otherwise put `velib-lab-data.zip` (given with this folder) **in this folder**, next to `LAB.md`.

### A. Docker (recommended: no Java, no Python, no pip on your laptop)
In a terminal opened in this folder (Docker Desktop started):
```bash
docker compose build                                                      # once, at home: ~650 MB, 5-10 minutes
docker compose run --rm lab python -m zipfile -e velib-lab-data.zip data  # once, if there is no data/raw/ folder
docker compose run --rm --service-ports lab python check_env.py           # must end with "All good"
```
Typing less: define `lab` once per terminal, then every command of this lab becomes `lab python …`:
```bash
alias lab='docker compose run --rm --service-ports lab'                    # macOS, Linux, WSL, Git Bash
# PowerShell:  function lab { docker compose run --rm --service-ports lab @args }
lab python part0_first_look.py
```
You edit the `.py` files with your usual editor; the container sees them (this folder is mounted), and what Spark writes into `data/` stays on your disk. The Spark UI is on http://localhost:4040 as usual. Port 4040 already taken on your laptop: `UI_PORT=4050 lab python …` (PowerShell: `$env:UI_PORT=4050`), then open :4050. Run **one** script at a time (a second one cannot get the same port).

### B. Local Python (no Docker)
**Python first**: check the version and create the venv *before* any `pip install` (activate the venv in EVERY new terminal):
```bash
python3 --version                                   # must print 3.11 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12, or see Troubleshooting for the 3.9/3.10 fallback'); sys.exit(v < (3, 11))"
python -m pip install -r requirements.txt           # pyspark, pandas, pyarrow (several minutes on a slow network)
python -m zipfile -e velib-lab-data.zip data        # 573 JSON files (works on every OS)
python check_env.py                                 # must end with "All good"
```
**Java 17 or newer** is needed by PySpark 4. `check_env.py` checks it *before* starting Spark. If your active Java is older but a JDK 17+ is already installed (macOS: Homebrew `openjdk@17`, Linux: `/usr/lib/jvm/…`), it prints the exact line to copy, for example `export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"` (the lab scripts also switch to it by themselves and say so in one line). No JDK 17 at all: `brew install openjdk@17` (macOS), `sudo apt install openjdk-17-jdk-headless` (Ubuntu, WSL), `winget install EclipseAdoptium.Temurin.17.JDK` (Windows), or take route A. `python find_java.py` shows which Java Spark would use.
Inside the venv, `python` and `pip` are the right ones. Without a venv, Ubuntu/WSL and Homebrew Python refuse `pip install`
(`externally-managed-environment`) and Ubuntu has no `python` command (only `python3`).

**On the 3IL Linux VM** (Rodez): Java 17 and a ready Python environment with pyspark are already installed: skip the venv and `pip` lines of route B, just unzip the data and run `python check_env.py`.

### C. Google Colab (only if A and B both fail)
Open https://colab.research.google.com, *File > Upload notebook*, choose `colab.ipynb` from this folder, then run its cells in order: it asks you to upload the lab files (the kit zip, or a zip of this folder + `velib-lab-data.zip`), installs Java 17 if needed and pyspark, and has one cell per part. You edit the `.py` files in Colab's *Files* panel. No Spark UI there (look at the teacher's screen for Parts 0 and 4), and download your files before you leave (last cell).

> **If you see `UnsupportedClassVersionError … class file version 61.0` or `JAVA_GATEWAY_EXITED`:** Spark started with a Java older than 17.
> Run `python check_env.py`: it prints the `export JAVA_HOME=…` line to copy (or the install command). Copy it, run `check_env.py` again.
> Still stuck after 5 minutes: switch to route A (Docker) and call the teacher.

If `check_env.py` fails, read the `FAIL` line, fix it, run it again. Stuck for more than 5 minutes: call the teacher.

You work in the `.py` files of this folder. Each file is cut into steps with `# %%` markers: run the whole file (`python part1_raw_to_fmt.py`) or, if your editor supports it (VS Code, PyCharm), run it cell by cell. Replace each `None  # TODO` with your code; a step still `None` stops the script with a one-line message (no crash), and the steps before it are kept.

## How you are checked (every step, every question)
- **Steps** (1.2, 1.3 …, the rows of the tables below): nothing to copy by hand. Steps that write a table are read back from `data/`; steps that only print a number call `record("1.2", …)`, which saves it in `data/lab_results.json`.
- **Questions** (ids **Q0.1 … Q5.3**, in bold below and in the comments of the scripts): write your answer in **`my_answers.py`**, next to its id: a number (`200`), the letter of a multiple choice in quotes (`"c"`), or a name in quotes (`"_corrupt_record"`). The choices are written in `my_answers.py`.
- **After each part, run `python check_results.py`** (Docker: `lab python check_results.py`; one part only: `python check_results.py 1`). It prints ✓ or ✗ for every id, a one-line hint for each ✗ (where the notion is explained: a box of this file or a slide of the course deck), then `Part 1: 14 / 21 correct (67%)` and an overall %. It never prints the answer of a question.
- **`ANSWERS.md`** explains every answer (click an id to open it). Open one **only after you tried**: a wrong guess you correct teaches more than an answer you read. Nothing is graded.
- ★ = optional (stretch): counted apart, never in the %.
- **Part 1 not finished and time is running?** Run `python catchup.py 2` (or 3, 4, 5: the part you want to start; Docker: `lab python catchup.py 2`). It asks first, then puts the fmt tables of a reference Part 1 in `data/fmt` (Parquet only, no code); your own tables, if any, are moved to `data/_before_catchup_<time>/`, never deleted. Parts 2–4 offer it themselves when the fmt layer is missing. `check_results.py` then shows those Part 1 tables as **↺ given by catchup.py** (not counted); run `part1_raw_to_fmt.py` later to write your own, it replaces them.

Open the **Spark UI** (http://localhost:4040) whenever a script is running: it shows what Spark really does.

## Finding a slide of the deck
The slide numbers of this lab are those of the full course deck `pyspark-intro-2027.pptx` (number in the footer). Every reference also gives the slide **title**: in another version of the deck, look for the title. The short 24-min version `pyspark-intro-2027-24min.pptx` shows only 18 slides and keeps the others as **hidden** slides of the same file (open it in edit mode, or ask the teacher for the full deck).

| Full deck | Title | 24-min version |
|---|---|---|
| 10 | Vocabulary (job, stage, task) | slide 5 |
| 13–14 | Predict, then reveal (+ the answer) | hidden slides 28–29 |
| 22 | Completion problem (emptiest hours) | hidden slide 34 |
| 27 | ConcepTest: which step creates the Exchange | hidden slide 36 |
| 28 | Reading a plan | hidden slide 37 (shown slide 14 "Reading a plan · the S13 data" explains the same `Exchange`) |
| 29 | Partitions | hidden slide 38 |
| 30 | Partitioning on disk | hidden slide 39 |
| 32–33 | Caching · cache() when it pays | hidden slides 41–42 |
| 35 | The lab · raw → fmt → agg | hidden slide 44 |
| 39 | Spark UI · a reading path | hidden slide 48 |
| 40 | Common pitfalls | hidden slide 49 |
| 43 | Join strategies | slide 15 |
| 51 | Spark SQL | hidden slide 59 |
| 62 | Bad records: the read mode decides… (lab helper, step 1.2) | hidden slide 70 |
| 63 | Window functions: lag and lead… (lab helper, Part 3) | hidden slide 71 |

---

## Part 0 — First look (10 min, `part0_first_look.py`)
Run the script, read the output, answer the questions in `my_answers.py`. Nothing to code. Keep the Spark UI open (http://localhost:4040, **Jobs** tab) while it waits for Enter.

> **You will need (course deck: slide 10 "Vocabulary" and slides 13–14 "Predict, then reveal"; slide numbers and titles: [Finding a slide of the deck](#finding-a-slide-of-the-deck)):** a *transformation* (`select`, `filter`, `explode`…) only builds a plan; an *action* (`show`, `count`, `collect`, `write`) runs it as **at least one job**. Reading JSON *without* a schema is also a job: Spark reads the file to guess the schema. With Adaptive Query Execution, an action that needs a shuffle (`count()` after a `filter`) shows as 2 jobs. The Jobs tab lists them in order: match them with the lines of the script.

- **Q0.1** How many stations does this one poll contain?
- **Q0.2** What type is `data.stations`? (multiple choice)
- **Q0.3** Why does `num_bikes_available_types` look like `[{NULL, 17}, {8, NULL}]`? (multiple choice)
- **Q0.4** The counters exist twice (`num_bikes_available` / `numBikesAvailable`): which do you keep in a clean table? (multiple choice)
- **Q0.5** How many jobs does the Jobs tab show for the whole script?

## Part 1 — raw → fmt (45 min, `part1_raw_to_fmt.py`)
**Goal:** a clean, typed, deduplicated Parquet table of station status, partitioned by day, plus a table of rejected rows.

> **You will need: read modes and corrupt records (before step 1.2; course deck: slide 62 "Bad records: the read mode decides what Spark does with them", a lab-helper slide after the references, hidden in the 24-min file).** When the JSON reader meets a record it cannot parse (here: a truncated file), its `mode` decides:
> `PERMISSIVE` (the default) keeps going and puts the raw text of the bad record into a string column, `_corrupt_record`, with nulls in the other columns; `DROPMALFORMED` drops it silently; `FAILFAST` stops the job with an error.
> With an explicit schema, the column must be **in the schema** (`STATUS_SCHEMA` of `common.py` has it). `columnNameOfCorruptRecord` only renames it. Example:
> ```python
> df = (spark.read.schema(SCHEMA_WITH_A_corrupt_record_STRING_FIELD)
>       .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").json(path)
>       .withColumn("source_file", F.col("_metadata.file_path")).cache())      # which file each row comes from
> bad = df.filter(F.col("_corrupt_record").isNotNull())                         # the unreadable records
> ```
> Spark refuses a query that reads *only* `_corrupt_record` from the JSON files: the `.cache()` (already in the script) avoids it.

> **You will need: one reason per row (step 1.6).** `F.when(c1, "r1").when(c2, "r2").when(c3, "r3")` is an *if / elif*: the **first** true condition wins, and a row that matches none gets `null` (no `.otherwise`). A **left** join keeps every status row; when the station is missing from `info`, its `capacity` is `null`: test it with `F.col("capacity").isNull()`. An inner join would silently drop those rows.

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

**Questions** (answer in `my_answers.py`):
- **Q1.1** (step 1.1) The name of the extra column at the top of the inferred schema.
- **Q1.2** (step 1.1) How many counters appear twice, under two spellings, in the inferred schema?
- **Q1.3** (step 1.1) Why is schema inference a bad idea in production? (multiple choice)
- **Q1.4** (step 1.2, experiment: add `.option("mode", "FAILFAST")` to the read, run, then remove it) What happens? (multiple choice)
- **Q1.5** (step 1.2) Why is `PERMISSIVE` the right mode for a data lake? (multiple choice)
- **Q1.6** (step 1.6b) Which toy row changes reason when the first two rules are swapped?
- **Q1.7** (step 1.6b) Which rule must come first?
- **Q1.8** Why do we *keep* the rejected rows instead of dropping them? (multiple choice)
- **Q1.9** Why is `raw` never modified? (multiple choice)
- **Q1.10** (step 1.7) How many `date=…` folders are in `data/fmt/stationfeed/station_status`?
- **Q1.11** (step 1.7) Which is smaller on disk, `data/raw` (JSON) or `data/fmt` (Parquet)?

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

> **You will need (course deck):** `F.broadcast(small_df)` in a join (slide 43 "Join strategies"), `F.hour("polled_at")` (slide 22 "Completion problem"), SQL on a temp view with `df.createOrReplaceTempView("name")` then `spark.sql("SELECT …")` (slide 51 "Spark SQL"). A boolean is not a number: average `(F.col("bikes") == 0).cast("int")`, not the boolean itself.

**Questions** (answer in `my_answers.py`):
- **Q2.1** (step 2.4) Which hour of the day has the highest `empty_share`?
- **Q2.2** (step 2.4) Why is there a dip of empty stations around 5–6 a.m.? (multiple choice)
- **Q2.3** (step 2.1) Why broadcast the station table in the join? (multiple choice)
- **Q2.4** (step 2.5) What is the difference, for Spark, between the DataFrame version and the SQL version? (multiple choice)

## Part 3 — Empty-station events (30 min, `part3_empty_events.py`)
This is the **batch version of tomorrow's Kafka lab**: Kafka lab script 2 (*what changed?*) and script 3 (*became empty / no longer empty*), but on files with window functions.

> **You will need: window functions (course deck: slide 63 "Window functions: lag and lead read the previous and the next row", a lab-helper slide after the references, hidden in the 24-min file; slide 35 "The lab · raw → fmt → agg" names them).** A window function computes a value for each row from *other rows of the same group*, without collapsing the rows like `groupBy` does.
> ```python
> from pyspark.sql import Window
> w = Window.partitionBy("station_id").orderBy("polled_at")         # one group per station, in time order
> df = df.withColumn("prev_bikes", F.lag("bikes").over(w))          # value of the PREVIOUS row (null on the 1st row)
> df = df.withColumn("next_at", F.lead("polled_at").over(w))        # value of the NEXT row (null on the last row)
> ```
> - `lag` / `lead` read the previous / next **row**, whatever the time between them.
> - Minutes between two timestamps: `(F.col("t2").cast("long") - F.col("t1").cast("long")) / 60` (a timestamp cast to `long` = seconds).
> - `Window.orderBy(...)` **without** `partitionBy` puts all rows in one partition, so one task does all the work; Spark warns `No Partition Defined for Window operation!` (deck slide 40 "Common pitfalls").
> - For 3.6: `F.abs(x)` = absolute value, `F.date_format("polled_at", "HH:mm")` = time of day as text.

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
- 3.5: one row per distinct `polled_at`; the window has no `partitionBy`: Spark warns you, read the warning. Keep a column named `gap_minutes`.
- 3.6: `with_prev.filter(F.abs(F.col("bikes") - F.col("prev_bikes")) >= 10)`, then `groupBy` the time of day, `count`, most frequent first; `truck_time` = the first `"HH:mm"`.
</details>

**Questions** (answer in `my_answers.py`):
- **Q3.1** (step 3.5) What does the warning `No Partition Defined for Window operation!` mean? (multiple choice)
- **Q3.2** (step 3.5) What are the two holes of about 10 minutes? (multiple choice)
- **Q3.3** (step 3.3) A station became empty *during* the 85-minute outage: what does your events table show? (multiple choice)
- **Q3.4 ★** (step 3.6) What happens at the time of day you found? (multiple choice)

## Part 4 — What did Spark just do? (10 min, `part4_understand.py`)
Run it, look at the plan and at the Spark UI, answer in `my_answers.py`: shuffle (`Exchange`), filters, partitions and tasks, caching. The course deck explains each notion: reading a plan (slides 27–28 "ConcepTest" + "Reading a plan"), partitions and tasks (slides 10 "Vocabulary", 29 "Partitions"), partitioning on disk (slide 30 "Partitioning on disk"), cache (slides 32–33 "Caching" + "cache() · when it pays"), the Spark UI (slide 39 "Spark UI · a reading path").
- **Q4.1** Which step creates the `Exchange hashpartitioning` node, the shuffle? (multiple choice)
- **Q4.2** What does `PushedFilters` mean? (multiple choice)
- **Q4.3** Add `.filter("date = '2026-11-16'")` and run `explain()` again: what changes? (multiple choice)
- **Q4.4** How many tasks run in the stage that reads the Parquet files?
- **Q4.5** Compared with the **2nd** run (not the 1st), what does the cache give? (multiple choice)
- **Q4.6 ★** (end of the file, ≈ 20 s more: three questions asked on the same costly DataFrame) Why does the cache pay there? (multiple choice)

## Part 5 — Stretch (if you are done, `part5_stretch.py`)
Three open questions: Parquet vs JSON, a Python UDF (user-defined function) vs a built-in function, and a one-hour tumbling window (tomorrow's streaming). Write your own code in the file.

> **You will need: a Python UDF and a time window (not in the course deck's main part).**
> ```python
> from pyspark.sql import types as T
> @F.udf(T.StringType())                                   # a Python function Spark calls once per row
> def level(bikes, capacity): return "empty" if bikes == 0 else "ok"
> df.withColumn("level", level("bikes", "capacity"))
> df.groupBy("station_id", F.window("polled_at", "1 hour")).agg(...)   # tumbling 1-hour windows: column window.start / window.end
> ```

- **Q5.1 ★** (a) Which format answers `count()` and `avg(one column)` faster, and why? (multiple choice)
- **Q5.2 ★** (b) Which node of the UDF plan (`explain()`) shows that rows travel to Python and back? (a name)
- **Q5.3 ★** (c) Sorted by bikes returned, at what time (`"HH:MM"`) does the top 1-hour window start?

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
- `Java gateway process exited`, `JAVA_GATEWAY_EXITED`, `UnsupportedClassVersionError`, `bad array subscript`: Java is missing or older than 17. Run `python check_env.py` and copy the `export JAVA_HOME=…` line it prints (box of the Setup section), or use route A (Docker).
- `PATH_NOT_FOUND` on `data/raw` (or `check_env.py` finds 0 JSON files): unzip the dataset inside this folder, so that `data/raw/` sits next to `LAB.md`.
- `Python worker failed`, Python version mismatch: use the same Python for `pip` and `python` (`python -m pip install pyspark`).
- Windows: errors mentioning `winutils` or `HADOOP_HOME` when *writing* Parquet: use route A (Docker) or WSL; still failing, tell the teacher.
- The Spark UI is on **4041** (or 4042…) instead of 4040: another script is still running (Part 0 and Part 4 wait for Enter). Press Enter there, or open the port printed at the start of your script.
- A huge one-line `{"ts": ..., "level": "ERROR", ...}` message before the traceback: that is Spark 4 logging your error. Read the **last lines** of the traceback: `[ERROR_CLASS] Cannot resolve ...` says what is wrong.
- `python check_results.py` shows ✗ *not done yet*: that step was not run yet (or your script stopped before it); ✗ *not answered yet*: the id is still `None` in `my_answers.py`. `my_answers.py cannot be read`: a typo in that file (a missing comma or quote): fix the line it names.
- To start a part again from zero: run its script again (the tables are overwritten); delete `data/lab_results.json` to forget every recorded step.
- `check_env.py` says your Java is older than 17 or your Python older than 3.11 and you cannot upgrade: install the older Spark line instead, `python -m pip install "pyspark==3.5.*" "pandas>=2.2,<3" "pyarrow>=18"` (works with Java 8/11/17 and Python 3.9+; tested with Python 3.9, 3.10 and 3.11 and Java 11), then run `check_env.py` again.
- `externally-managed-environment` when you run `pip install`: you are not in the venv. Run `source .venv/bin/activate` (Windows: `.venv\Scripts\Activate.ps1`) and try again.
- Out of memory (`java.lang.OutOfMemoryError` or the machine swapping): make sure only one lab script runs at a time (a script still waiting for Enter keeps its Spark driver alive: press Enter or Ctrl+C there), close other heavy apps, and end each script with `spark.stop()`. Closing a Spark UI browser tab frees nothing in Spark. Still failing: tell the teacher.
