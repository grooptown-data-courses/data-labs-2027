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
| B. Local Python (macOS, Linux, WSL 2; **not native Windows**) | Python 3.11+ **and Java 17+** | `python part1_raw_to_fmt.py` (in the venv) |
| C. Google Colab (last resort) | a Google account | a cell of `colab.ipynb` |

> **On Windows: route A (Docker Desktop) or GitHub Codespaces (box below), never route B in PowerShell.** On native
> Windows, Spark 4.3 can read the data but cannot **write** Parquet files without extra Hadoop binaries
> (`winutils.exe`, `hadoop.dll`), and every part from Part 1 on writes Parquet. Do not download those binaries from
> the web. Already using WSL 2 (Ubuntu)? Route B works there, with the Linux commands, in the Ubuntu terminal.

> **Routes A and B both fail on your laptop?** Before Colab, use **GitHub Codespaces** (route 2 of the student repository), in the browser, same commands and same check: on the page of the
> student repository, *Code > Codespaces > Create codespace on main*, then in its terminal:
>
> ```bash
> bash .devcontainer/setup_lab.sh pyspark-lab
> ```
>
> then the `cd` and `source` lines it prints (README of the student repository, §2; stop the codespace when you
> are done).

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
python3 -m venv .venv                               # older python3? use python3.12 -m venv .venv
source .venv/bin/activate
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12, or see Troubleshooting for the 3.9/3.10 fallback'); sys.exit(v < (3, 11))"
python -m pip install -r requirements.txt           # pyspark, pandas, pyarrow (several minutes on a slow network)
python -m zipfile -e velib-lab-data.zip data        # 573 JSON files (works on every OS)
python check_env.py                                 # must end with "All good"
```
**Windows (PowerShell)**: do not take route B. Native Windows Spark cannot write Parquet files without extra Hadoop binaries (`winutils.exe`, `hadoop.dll`), and `check_env.py` would stop on its line *Spark writes and reads Parquet*: take route A (Docker Desktop) or GitHub Codespaces (box above), or work inside WSL 2 (Ubuntu) with the Linux commands above.

**Java 17 or newer** is needed by PySpark 4. `check_env.py` checks it *before* starting Spark. If your active Java is older but a JDK 17+ is already installed (macOS: Homebrew `openjdk@17`, Linux: `/usr/lib/jvm/…`), it prints the exact `export JAVA_HOME=…` line to copy into your terminal (the lab scripts also switch to it by themselves and say so in one line). No JDK 17 at all: install it with the line of your system, or take route A.
```bash
brew install openjdk@17                             # macOS
sudo apt install openjdk-17-jdk-headless            # Ubuntu, WSL
winget install EclipseAdoptium.Temurin.17.JDK       # Windows
```
Which Java would Spark use?
```bash
python find_java.py
```

**Other Docker stacks still running?** On route B, `check_env.py` lists the containers of other labs that are still up (they take memory from Spark) and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them. To stop them without the question:
```bash
python check_env.py --yes
```
On route A the check runs inside the lab container and cannot see them: it prints a NOTE. On your laptop, list the running containers, then stop the ones you do not need now (with the names `docker ps` shows):
```bash
docker ps
docker stop <names>
```
Inside the venv, `python` and `pip` are the right ones. Without a venv, Ubuntu/WSL and Homebrew Python refuse `pip install`
(`externally-managed-environment`) and Ubuntu has no `python` command (only `python3`).

**On the 3IL Linux VM** (Rodez): Java 17 and a ready Python environment with pyspark are already installed: skip the venv and `pip` lines of route B, just unzip the data and run:
```bash
python check_env.py
```

### C. Google Colab (only if A and B both fail)
Open the notebook straight from the student repository: https://colab.research.google.com/github/grooptown-data-courses/data-labs-2027/blob/main/pyspark-lab/student/colab.ipynb (or, if you have this folder, https://colab.research.google.com, *File > Upload notebook*, choose `colab.ipynb`). Run its cells in order. To get the lab files, run cell **1A** (it downloads them from the student repository, nothing to click) or, if the teacher gave you the kit zip, cell **1B**: 1B **waits** until you click **Choose files** under it. The notebook then installs Java 17 if needed and pyspark, and has one cell per part. You edit the `.py` files in Colab's *Files* panel. The `Cgroup`, `incubator modules` and `NativeCodeLoader` warning lines are normal there. No Spark UI there (look at the teacher's screen for Parts 0 and 4), and download your files before you leave (last cell).

> **If you see `UnsupportedClassVersionError … class file version 61.0` or `JAVA_GATEWAY_EXITED`:** Spark started with a Java older than 17.
> Run the setup check again: it prints the `export JAVA_HOME=…` line to copy (or the install command). Copy it, run the check again.
> ```bash
> python check_env.py
> ```
> Still stuck after 5 minutes: switch to route A (Docker) and call the teacher.

If `check_env.py` fails, read the `FAIL` line, fix it, run it again. Stuck for more than 5 minutes: call the teacher.

You work in the `.py` files of this folder. Each file is cut into steps with `# %%` markers: run the whole file, for example Part 1:
```bash
python part1_raw_to_fmt.py
```
or, if your editor supports it (VS Code, PyCharm), run it cell by cell. Replace each `None  # TODO` with your code; a step still `None` stops the script with a one-line message (no crash), and the steps before it are kept.

## How you are checked (every step, every question)
- **Steps** (**Step 1.2**, **Step 1.3** …, one block each below): nothing to copy by hand. Steps that write a table are read back from `data/`; steps that only print a number call `record("1.2", …)`, which saves it in `data/lab_results.json`.
- **Questions** (ids **Q0.1 … Q5.3**, in bold below and in the comments of the scripts): write your answer in **`my_answers.py`**, next to its id: a whole number (`1234`), the letter of a multiple choice in quotes (`"c"`), a name in quotes (`"station_id"`) or a time in quotes (`"17:30"`). The choices are written in `my_answers.py`. Each question in `my_answers.py` ends with a **`→` line that says the exact answer format** (one letter in quotes, a whole number without quotes, a name or a time in quotes…) with an example that is never the answer; the same `→` line sits under each question below.
- **After each part, run the check** (one part only: add its number, e.g. `check_results.py 1`; Docker route: start the line with `lab`):
  ```bash
  python check_results.py
  ```
  It prints ✓ or ✗ for every id, a one-line hint for each ✗ (where the notion is explained: a box of this file or a slide of the course deck), then two lines per part, `Part 1: 14 / 21 checks right · 3 wrong, 4 not done yet` and `Part 1: 66% right · ✗ not done yet: …` (the % counts right answers only; `Part 1: 100% right · ✓ done, go to Part 2` means the part is finished), and the same two lines for the overall total. It never prints the answer of a question.
- **`ANSWERS.md`** explains every answer (click an id to open it). Open one **only after you tried**: a wrong guess you correct teaches more than an answer you read. Nothing is graded.
- ★ = optional (stretch): counted apart, never in the %.
- **Part 1 not finished and time is running?** Run the catch-up with the part you want to start (2, 3, 4 or 5; Docker route: start the line with `lab`):
  ```bash
  python catchup.py 2
  ```
  It asks first, then puts the fmt tables of a reference Part 1 in `data/fmt` (Parquet only, no code); your own tables, if any, are moved to `data/_before_catchup_<time>/`, never deleted. Parts 2–4 offer it themselves when the fmt layer is missing. `check_results.py` then shows those Part 1 tables as **↺ given by catchup.py** (not counted); run `part1_raw_to_fmt.py` later to write your own, it replaces them.

Open the **Spark UI** (http://localhost:4040) whenever a script is running: it shows what Spark really does.

## Finding a slide of the deck
The slide numbers of this lab are those of the full course deck `pyspark-intro-2027.pptx` (number in the footer). Every reference also gives the slide **title**: in another version of the deck, look for the title. The short 24-min version `pyspark-intro-2027-24min.pptx` shows only 18 slides and keeps the others as **hidden** slides of the same file (open it in edit mode, or ask the teacher for the full deck).

| Full deck | Title | 24-min version |
|---|---|---|
| 12 | Vocabulary (job, stage, task) | slide 5 |
| 15–16 | Predict, then reveal (+ the answer) | hidden slides 30–31 |
| 24 | Completion problem (emptiest hours) | hidden slide 36 |
| 29 | ConcepTest: which step of this query is the shuffle | hidden slide 38 |
| 30 | Reading a plan | hidden slide 39 (shown slide 14 "Reading a plan · the S13 data" explains the same `Exchange`) |
| 31 | Partitions | hidden slide 40 |
| 32 | Partitioning on disk | hidden slide 41 |
| 34 | cache() · when it pays | hidden slide 43 |
| 36 | The lab · raw → fmt → agg | hidden slide 45 |
| 40 | Spark UI · a reading path | hidden slide 49 |
| 41 | Common pitfalls | hidden slide 50 |
| 44 | Join strategies | slide 15 |
| 52 | Spark SQL | hidden slide 60 |
| 63 | Bad records: the read mode decides… (lab helper, step 1.2) | hidden slide 71 |
| 64 | Window functions: lag and lead… (lab helper, Part 3) | hidden slide 72 |

---

## How a step is written
Each step below first says, in a few plain sentences, what we do and why in the story, and defines every new word where it first appears; then comes the code skeleton (replace each `___`, keep the rest as it is), and a last sentence says what you should see in the terminal, so you know it worked *before* you run `check_results.py`. The ids (**Step 1.2**, **Q1.4**) are the ones `check_results.py` prints.

## Part 0 — First look (10 min, `part0_first_look.py`)
Nothing to code: run the script, read its output, answer Q0.1–Q0.5 in `my_answers.py`. Keep the Spark UI open (http://localhost:4040, **Jobs** tab) while the script waits for Enter.

> **You will need (course deck: slide 12 "Vocabulary" and slides 15–16 "Predict, then reveal"; slide numbers and titles: [Finding a slide of the deck](#finding-a-slide-of-the-deck)):** a *transformation* (`select`, `filter`, `explode`…) only builds a plan; an *action* (`show`, `count`, `collect`, `write`) runs it as **at least one job**. Reading JSON *without* a schema is also a job: Spark reads the file to guess the schema. With Adaptive Query Execution, an action that needs a shuffle (`count()` after a `filter`) shows as 2 jobs. The Jobs tab lists them in order: match them with the lines of the script.

**0a · Open one poll file.**
Before we decide what a clean table looks like, let us see what the operator really sends us every 5 minutes. Each file is a **poll**: one JSON file with the state of every station at one moment. Spark describes it with a **schema**, the list of columns and their types; some columns are a **struct**, a column made of named sub-fields (`data.stations`), and some hold an **array**, a list of values inside one cell.

Run Part 0 (Docker route: `lab python part0_first_look.py`) and read the cells of the script next to their output:
```bash
python part0_first_look.py
```

You should see `Spark 4.… - Spark UI: http://…:4040`, then a schema starting with `root`, with `data` (holding `stations`), `lastUpdatedOther` and `ttl`; then a **one-row** table with `lastUpdatedOther` and `n_stations` (Q0.1); then 5 rows of stations, one column per field, where `num_bikes_available` and `numBikesAvailable` both appear (Q0.4). Answer **Q0.1**, **Q0.2**, **Q0.3**, **Q0.4** below.

**0b · Count the jobs.**
Now we link each line of the script to the work Spark really did. A **job** is the work one action starts, and the Jobs tab of the Spark UI lists them; a transformation is **lazy**: it waits until an action needs its result, so it starts no job by itself.

When the script prints `Look at http://localhost:4040 (Jobs, then SQL/DataFrame tab), then press Enter…`, open the **Jobs** tab, count the jobs, and click one to see which line made it. Then press Enter.

You should see the line `empty stations in this poll: …` just before the prompt, and a list of *completed* jobs in the UI, the most recent at the top; their number is Q0.5.

- **Q0.1** How many stations does this one poll contain?
  → *a whole number, digits only, no quotes, e.g. 1234*
- **Q0.2** What type is `data.stations`? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q0.3** Why does `num_bikes_available_types` look like `[{NULL, 17}, {8, NULL}]`? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q0.4** The counters exist twice (`num_bikes_available` / `numBikesAvailable`): which do you keep in a clean table? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q0.5** How many jobs does the Jobs tab show for the whole script?
  → *a whole number, digits only, no quotes, e.g. 1234*

Then:
```bash
python check_results.py 0
```
→ `Part 0: 5 / 5 checks right · 0 wrong, 0 not done yet` and `Part 0: 100% right · ✓ done, go to Part 1`.

## Part 1 — raw → fmt (45 min, `part1_raw_to_fmt.py`)
In this part we build a clean, typed, deduplicated Parquet table of station status, partitioned by day, plus a table of rejected rows. Fill the `None  # TODO` of `part1_raw_to_fmt.py` one step at a time, and run the script again after each one: it stops with a one-line message at the first TODO still empty, so you always see how far you are.

> **You will need: read modes and corrupt records (before step 1.2; course deck: slide 63 "Bad records: the read mode decides what Spark does with them", a lab-helper slide after the references, hidden in the 24-min file).** When the JSON reader meets a record it cannot parse (here: a truncated file), its `mode` decides:
> `PERMISSIVE` (the default) keeps going and puts the raw text of the bad record into a string column, `_corrupt_record`, with nulls in the other columns; `DROPMALFORMED` drops it silently; `FAILFAST` stops the job with an error.
> With an explicit schema, the column must be **in the schema** (`STATUS_SCHEMA` of `common.py` has it). `columnNameOfCorruptRecord` only renames it. Example:
> ```python
> df = (spark.read.schema(SCHEMA_WITH_A_corrupt_record_STRING_FIELD)
>       .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").json(path)
>       .withColumn("source_file", F.col("_metadata.file_path")).cache())      # which file each row comes from
> bad = df.filter(F.col("_corrupt_record").isNotNull())                         # the unreadable records
> ```
> Spark refuses a query that reads *only* `_corrupt_record` from the JSON files: the `.cache()` (already in the script) avoids it.

**Step 1.1 · Let Spark guess the schema of all the files.**
This first step shows why a data platform never lets the engine guess the structure of its input. Without `.schema(...)`, `spark.read.json(path)` does **schema inference**: Spark reads the files once just to guess the columns and their types. The script also sets **`recursiveFileLookup`**, which reads the files of every sub-folder (here one folder per day).

There is nothing to write: run the script and read the first schema it prints, and notice how long it takes before anything appears.

You should see a long schema starting with `root`; its **first** line is a column that no poll file contains (Q1.1), and some counters appear twice, in two spellings (Q1.2). Then the script stops at `>>> TODO 1.2 is still empty`.

**Step 1.2 · Read with the given schema; find the unreadable files.**
Now we read the 572 polls with the schema *we* decided, and we find the files the reader could not parse, instead of crashing or losing them silently. In `PERMISSIVE` mode the reader puts a record it cannot parse into the column **`_corrupt_record`** (box above). The hidden column **`_metadata.file_path`** tells which file each row comes from (the script renames it `source_file`), and **`distinct()`** keeps one copy of each value, so counting the distinct paths counts the files.

In TODO 1.2, replace the two `None`:
```python
n_files = raw.select("source_file").___().count()            # how many different files were read
corrupt = raw.filter(F.col("_corrupt_record").___())          # the rows of the unreadable files
```
Then do the experiment of Q1.4: add `.option("mode", "FAILFAST")` after `.schema(STATUS_SCHEMA)`, run, read the error, and **remove it**.

You should see `files read: 572 | unreadable files: 2`, `[lab] step 1.2 recorded: [572, 2]`, then a table with the 2 file paths (one on 16/11 at 08:35, one on 17/11 at 05:35).

**Step 1.3 · Flatten: one row per station per poll, with clean names and types.**
A poll file is one big array; we turn it into a table with one row per (poll, station), keeping only the snake_case counters, with booleans for the 0/1 flags and real timestamps. **`F.explode(array)`** (given in the script) makes one output row per element of the array, and each element becomes a struct `s` whose sub-fields you read as **`s.field`**. Give every new column its name with **`.alias("name")`**: without it Spark calls it `(s.is_renting = 1)` and Part 2 cannot find `is_renting`. The field `last_reported` is in **epoch seconds**, a time written as seconds since 1970-01-01, and `F.timestamp_seconds(...)` turns it into a timestamp.

Write one line per TODO 1.3, on this model (the first one is complete, copy its shape):
```python
bikes            = F.col("s.num_bikes_available").alias("bikes")
docks            = F.col("s.___").alias("docks")
is_installed     = (F.col("s.is_installed") == ___).alias("is_installed")   # a comparison gives a boolean
is_renting       = ___                                                      # same shape, field is_renting
is_returning     = ___                                                      # same shape, field is_returning
last_reported_at = F.timestamp_seconds("s.___").alias("___")
```

You should see `rows after flatten: 114000` and `[lab] step 1.3 recorded: 114000` (570 readable polls × 200 stations).

**Step 1.4 · Remove the duplicates of the retries.**
When the feed does a **retry**, the sender sends a file again because it did not get an answer, so the same poll is there twice; a clean table keeps it once. **`dropDuplicates([cols])`** keeps one row for each combination of the listed columns. A poll **of a station** is identified by two columns: which ones?
```python
status = status.dropDuplicates([___, ___])
```

You should see `duplicates removed: 2400` (12 retried files × 200 stations).

**Step 1.5 · Write the station reference data (given).**
We store the station list (name, capacity…) in `fmt` too, because Steps 1.6 and Part 2 join with it. This is **reference data**: a small, slowly changing table that describes the things the facts talk about (here the 198 known stations). There is nothing to write: the cell runs once your TODOs above are filled.

You should see nothing printed, but a folder `data/fmt/stationfeed/station_information/` appears (198 rows, checked by `check_results.py`).

> **You will need: one reason per row (step 1.6).** `F.when(c1, "r1").when(c2, "r2").when(c3, "r3")` is an *if / elif*: the **first** true condition wins, and a row that matches none gets `null` (no `.otherwise`). A **left** join keeps every status row; when the station is missing from `info`, its `capacity` is `null`: test it with `F.col("capacity").isNull()`. An inner join would silently drop those rows.

**Step 1.6 · Give each bad row one reason, and keep it.**
We now separate the rows we can trust from the ones we cannot, **without deleting** the bad ones. Each **validation rule** is a condition a valid row must meet, and a rejected row gets one **reject reason**: the name of the first rule it breaks, in this order: `unknown_station`, `negative_value`, `over_capacity`. The rejected rows go to the **quarantine**, the table of rejected rows (`data/fmt/.../rejected`), kept for the people who will fix the source. The **left join** with the station list (box above) is given, and so is the split into `valid` / `rejected`.

In TODO 1.6, write the three `.when` in the order above:
```python
reason = (F.when(F.col("capacity").___(), "unknown_station")
          .when((F.col("bikes") < 0) | (___), "negative_value")
          .when(___, "over_capacity"))                       # more bikes than the station can hold
```

You should see a 3-row table `negative_value 18`, `over_capacity 14`, `unknown_station 1116` (sorted by name), then the first toy table of 1.6b.

**Step 1.6b · Swap two rules: does the order matter?**
No row of the dataset breaks two rules at once, so we test what the order of the rules changes on 3 hand-made rows, given in `toy`. These are **toy rows**: a tiny DataFrame written by hand to test a rule on a case the real data does not contain.

In TODO 1.6b, set `swapped` to a copy of your `reason` with its first two `.when(...)` lines exchanged (`negative_value` first). The script prints the toy rows with `reason`, then with `swapped`.

You should see two tables of 3 rows (`station_id` 1, 2, 3) and `[lab] step 1.6b recorded: [...]`. Exactly **one** row has a different `reject_reason` in the second table: that is Q1.6. Think about which team fixes each kind of error (Q1.7).

**Step 1.7 · Write the valid rows as Parquet, partitioned by day.**
This is the clean `fmt` table that Parts 2–4 read: valid rows only, one folder per day. We write it as **Parquet**, a columnar, compressed file format with its schema inside. **`partitionBy("date")`** makes one sub-folder `date=2026-11-16/` per value, so a query on one day opens one folder; **`mode("overwrite")`** replaces the table if it exists, so the script can be run again; and **`repartition("date")`** makes one task per day before writing, so you get one file per day instead of many small ones.

In place of the comment `# TODO 1.7` (before the line that writes `rejected`), write:
```python
(valid.withColumn("date", F.to_date(___))
      .repartition("date")
      .write.mode(___).partitionBy(___).parquet(FMT_STATUS))
```

You should see `fmt rows: 110452`, then a table `2026-11-16 | 287 | 56808` and `2026-11-17 | 271 | 53644` (date, polls, rows), and in your file explorer the `data/fmt/stationfeed/station_status/date=…` folders (Q1.10).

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
  → *the column name in quotes, exactly as printSchema() writes it (underscores included), e.g. "station_id"*
- **Q1.2** (step 1.1) How many counters appear twice, under two spellings, in the inferred schema?
  → *a whole number, digits only, no quotes, e.g. 1234*
- **Q1.3** (step 1.1) Why is schema inference a bad idea in production? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q1.4** (step 1.2, experiment: add `.option("mode", "FAILFAST")` to the read, run, then remove it) What happens? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q1.5** (step 1.2) Why is `PERMISSIVE` the right mode for a data lake? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q1.6** (step 1.6b) Which toy row changes reason when the first two rules are swapped?
  → *the number of the toy row: 1, 2 or 3, no quotes, e.g. 3*
- **Q1.7** (step 1.6b) Which rule must come first?
  → *one of the three rule names in quotes, spelt as above, e.g. "over_capacity"*
- **Q1.8** Why do we *keep* the rejected rows instead of dropping them? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q1.9** Why is `raw` never modified? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q1.10** (step 1.7) How many `date=…` folders are in `data/fmt/stationfeed/station_status`?
  → *a whole number, digits only, no quotes, e.g. 1234*
- **Q1.11** (step 1.7) Which is smaller on disk, `data/raw` (JSON) or `data/fmt` (Parquet)?
  → *ONE letter in quotes, e.g. "c"*

Then:
```bash
python check_results.py 1
```
→ `Part 1: 21 / 21 checks right · 0 wrong, 0 not done yet` and `Part 1: 100% right · ✓ done, go to Part 2`.

## Part 2 — fmt → agg (25 min, `part2_fmt_to_agg.py`)
In this part we answer the operator's questions with joins and aggregations, then write the same question in SQL.

> **You will need (course deck):** `F.broadcast(small_df)` in a join (slide 44 "Join strategies"), `F.hour("polled_at")` (slide 24 "Completion problem"), SQL on a temp view with `df.createOrReplaceTempView("name")` then `spark.sql("SELECT …")` (slide 52 "Spark SQL"). A boolean is not a number: average `(F.col("bikes") == 0).cast("int")`, not the boolean itself.

**Step 2.1 · Enrich the status rows with the station names and capacities.**
We build one table that has, on every poll of a renting station, its name, its capacity, the hour, how full it is and whether it is empty. To **enrich** the status rows is to add columns taken from another table with a join. The station table is small, so we use a **broadcast join**: the small table is copied whole to every executor, so the big one does not move (no shuffle for the join). We keep only **renting** stations, those that lend bikes (`is_renting`), because a closed station with 0 bikes is not an "empty station" problem. The **fill rate** is bikes / capacity (0 = empty, 1 = full).

Replace the `None` of TODO 2.1 (the comments of the script say the same):
```python
enriched = (
    status.join(F.broadcast(___), "station_id")
    .filter(F.col(___))                                        # renting stations only
    .withColumn("hour", F.hour(___))
    .withColumn("fill_rate", F.col(___) / F.col(___))
    .withColumn("is_empty", (F.col("bikes") == 0).cast(___))   # 1 if empty, else 0
)
```

You should see `enriched rows: 109083` (110,452 minus the polls of closed stations).

**Step 2.2 · Hourly occupancy of every station, every day.**
The operator's dashboard wants a table it can read directly: one row per station, day and hour. **`groupBy(...).agg(...)`** gives one output row per group, each column of `agg` computed over the rows of that group. The result belongs to the **agg layer**: tables that answer a question, written to `data/agg/`.

Fill TODO 2.2:
```python
occupancy = enriched.groupBy("station_id", "date", "hour").agg(
    F.count("*").alias("polls"),
    F.round(F.avg(___), 3).alias("avg_fill_rate"),
    F.___("bikes").alias("min_bikes"),
    F.___("is_empty").alias("empty_polls"),                    # how many polls of this hour were empty
)
```

You should see `station-hours: 9384`, then 5 rows starting with `6296 | 2026-11-16 | 0 | 12 | 0.735 | 25 | 0`.

**Step 2.3 · The 10 stations that are empty most often.**
This is the first list the operator asked for: where do users find no bike? We rank stations by their **empty share**, the share of a station's polls with 0 bike, which is simply the average of `is_empty`. Add a **tie-break**, a second sort column (`station_id`), so that equal shares always come out in the same order.

Fill TODO 2.3, with the columns `station_id, name, polls, empty_share`:
```python
top_empty = (enriched.groupBy("station_id", ___)
             .agg(F.count("*").alias("polls"), F.round(F.avg(___), 4).alias("empty_share"))
             .orderBy(F.desc(___), "station_id")
             .limit(___))
```

You should see a 10-row table whose first row is **Victor Cousin - Cujas**, 558 polls, `0.2294`, and second **Édouard Vaillant - Place Jean Jaurès**, `0.1918`; then `[lab] step 2.3 recorded: ['Victor Cousin - Cujas', 0.2294]`.

**Step 2.4 · The daily rhythm of the network.**
For each hour of the day, over the whole network and both days, we compute the average fill rate, the share of empty polls and the share of full polls. A station is **full** when no free dock is left (`docks == 0`): a user cannot return a bike there.

Fill TODO 2.4, with the columns `hour, avg_fill_rate, empty_share, full_share`, rounded to 4 decimals:
```python
rhythm = (enriched.withColumn("is_full", (F.col(___) == 0).cast("int"))
          .groupBy(___)
          .agg(F.round(F.avg("fill_rate"), 4).alias("avg_fill_rate"),
               F.round(F.avg(___), 4).alias("empty_share"),
               F.round(F.avg(___), 4).alias("full_share")))
```

You should see 24 rows, hours 0 to 23, the first one being `0 | 0.4273 | 0.0266 | 0.0305`. Read the `empty_share` column from top to bottom for Q2.1 and Q2.2.

**Step 2.5 · The same question as 2.3, in SQL.**
SQL and the DataFrame API are two ways to write the same query for the same engine; let us see it. A **temp view** is a name given to a DataFrame so SQL can read it (`enriched.createOrReplaceTempView("enriched")`, given), and **`spark.sql(...)`** runs a SQL query and gives a DataFrame back.

Write the query of TODO 2.5 (same columns, same rounding, same order):
```sql
SELECT station_id, name, COUNT(*) AS polls, ROUND(AVG(___), 4) AS empty_share
FROM enriched
GROUP BY ___
ORDER BY ___ DESC, station_id
LIMIT ___
```
Then compare `top_empty.explain()` and `top_empty_sql.explain()` (Q2.4).

You should see `SQL result identical to the DataFrame one: True`.

<details><summary>Hints</summary>

- 2.1: `status.join(F.broadcast(info), "station_id")` — the reference table is tiny, so each executor gets a full copy: no shuffle for the join.
- 2.2/2.3/2.4: `groupBy(...).agg(F.count("*").alias("polls"), F.round(F.avg(...), 3).alias(...))`.
- 2.5: `SELECT ... FROM enriched GROUP BY ... ORDER BY ... LIMIT 10`.
</details>

**Questions** (answer in `my_answers.py`):
- **Q2.1** (step 2.4) Which hour of the day has the highest `empty_share`?
  → *the hour as a whole number from 0 to 23, no quotes, e.g. 14 for 14:00-14:59*
- **Q2.2** (step 2.4) Why is there a dip of empty stations around 5–6 a.m.? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q2.3** (step 2.1) Why broadcast the station table in the join? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q2.4** (step 2.5) What is the difference, for Spark, between the DataFrame version and the SQL version? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*

Then:
```bash
python check_results.py 2
```
→ `Part 2: 10 / 10 checks right · 0 wrong, 0 not done yet` and `Part 2: 100% right · ✓ done, go to Part 3`.

## Part 3 — Empty-station events (30 min, `part3_empty_events.py`)
In this part we turn polls into **events** (a station became empty, it has bikes again) and find the holes of the feed. This is the **batch version of tomorrow's Kafka lab**: Kafka lab script 2 (*what changed?*) and script 3 (*became empty / no longer empty*), but on files with window functions.

> **You will need: window functions (course deck: slide 64 "Window functions: lag and lead read the previous and the next row", a lab-helper slide after the references, hidden in the 24-min file; slide 36 "The lab · raw → fmt → agg" names them).** A window function computes a value for each row from *other rows of the same group*, without collapsing the rows like `groupBy` does.
> ```python
> from pyspark.sql import Window
> w = Window.partitionBy("station_id").orderBy("polled_at")         # one group per station, in time order
> df = df.withColumn("prev_bikes", F.lag("bikes").over(w))          # value of the PREVIOUS row (null on the 1st row)
> df = df.withColumn("next_at", F.lead("polled_at").over(w))        # value of the NEXT row (null on the last row)
> ```
> - `lag` / `lead` read the previous / next **row**, whatever the time between them.
> - Minutes between two timestamps: `(F.col("t2").cast("long") - F.col("t1").cast("long")) / 60` (a timestamp cast to `long` = seconds).
> - `Window.orderBy(...)` **without** `partitionBy` puts all rows in one partition, so one task does all the work; Spark warns `No Partition Defined for Window operation!` (deck slide 41 "Common pitfalls").
> - For 3.6: `F.abs(x)` = absolute value, `F.date_format("polled_at", "HH:mm")` = time of day as text.

**Step 3.1 · The previous poll of each station.**
Next to each poll, we put the number of bikes the same station had at its previous poll. A **window** is the group and the order a window function looks at (`w` is given: per station, by time), and **`F.lag(col)`** gives the value of `col` on the previous row of the window (box above).

Fill TODO 3.1, with the columns `station_id, polled_at, bikes, prev_bikes`, and drop the first poll of each station (it has no previous one):
```python
with_prev = (status.select("station_id", "polled_at", "bikes", F.lag(___).over(w).alias("prev_bikes"))
                   .filter(F.col("prev_bikes").___()))
```

You should see `rows with a previous poll: 108886`.

**Step 3.2 · Keep the polls where something changed.**
This is the batch twin of the Kafka lab's "what changed?": most polls repeat the previous one, and the interesting rows are the changes. A **change** is a poll whose `bikes` differs from `prev_bikes`. Fill TODO 3.2: `changes = with_prev.filter(___ != ___)`.

You should see `polls with a change: 24268 of 108886`, then the 5 stations that change most (first: `85152599 | 299`).

**Step 3.3 · Label the events and write them to agg.**
The operator wants an alert list: when did a station *become* empty, and when did it have bikes again? Each line of it is an **event**, a row that says something happened at a moment (`became_empty`, `no_longer_empty`), as opposed to a **state** (how many bikes now).

Fill TODO 3.3, with the columns `station_id, polled_at, event`:
```python
events = (with_prev
          .withColumn("event", F.when((F.col("prev_bikes") > 0) & (___), "became_empty")
                                .when(___, "no_longer_empty"))
          .filter(F.col("event").___())                    # polls with no event get null: drop them
          .select("station_id", "polled_at", "event"))
```

You should see a 2-row table `became_empty | 784` and `no_longer_empty | 770`; the events are written to `data/agg/`.

**Step 3.4 ★ · How long does a station stay empty?**
We pair each `became_empty` with the next event of the same station and measure the time in between. **`F.lead(col)`** is the mirror of `lag`: the value of `col` on the **next** row of the window. An **empty period** runs from `became_empty` to the next `no_longer_empty`; a period still open at the end of the data is not counted.

Fill TODO 3.4, which gives two numbers:
```python
w_ev = Window.partitionBy("station_id").orderBy("polled_at")
durations = (events.withColumn("next_event", F.lead("event").over(w_ev))
                   .withColumn("next_at", F.lead(___).over(w_ev))
                   .filter((F.col("event") == "became_empty") & (F.col("next_event") == ___))
                   .withColumn("minutes_empty", (F.col("next_at").cast("long") - F.col(___).cast("long")) / 60))
row = durations.agg(F.count("*").alias("n"), F.round(F.avg("minutes_empty"), 1).alias("avg")).first()
n_periods, avg_minutes = row["n"], row["avg"]
```

You should see `[lab] step 3.4 recorded: [768, 34.6]` (768 periods, 34.6 minutes on average).

**Step 3.5 · Where did the data go? The holes of the feed.**
A poll should come every 5 minutes, so we look for every poll that came more than 7.5 minutes after the previous one, whatever the station. Such a **hole (gap)** is a time where the feed sent nothing; the margin above 5 minutes absorbs the **jitter**, the few seconds by which polls are late or early (so they are not exactly 5 min apart). Since the question is about the whole feed, the window here is **without `partitionBy`**: all rows go to one task, and Spark warns you (read the warning, it is Q3.1).

Fill TODO 3.5, with one row per hole and a column `gap_minutes`:
```python
polls = status.select("polled_at").___()                    # one row per poll time
w_all = Window.orderBy("polled_at")                          # no partitionBy, on purpose
gaps = (polls.withColumn("prev_poll", F.lag(___).over(w_all))
             .withColumn("gap_minutes", (F.col(___).cast("long") - F.col(___).cast("long")) / 60)
             .filter(F.col("gap_minutes") > ___))
```

You should see the warning `WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition…` (printed several times), then 3 rows: `2026-11-16 08:40:14` (≈ 10.0 min), `2026-11-17 03:30:12` (84.95 min), `2026-11-17 05:40:14` (≈ 9.9 min), and `[lab] step 3.5 recorded: [10, 10, 85]`.

**Step 3.6 ★ · Find the rebalancing truck.**
With **rebalancing**, the operator moves bikes by truck from full stations to empty ones. A normal poll moves a few bikes at most, while a truck makes a **jump**: a change of 10 bikes or more between two polls of a station. At what time of day does the truck come?

Fill TODO 3.6, which gives a `"HH:mm"` string:
```python
jumps = with_prev.filter(F.abs(___) >= 10)
by_time = (jumps.groupBy(F.date_format("polled_at", "HH:mm").alias("time_of_day")).count()
                .orderBy(F.desc("count"), "time_of_day"))
truck_time = by_time.first()[___]
```

You should see `[lab] step 3.6 recorded: …` with one time of day; `by_time.show(5)` (add it) shows that this time has several dozen jumps, far more than any other.

<details><summary>Hints</summary>

- 3.1: `F.lag("bikes").over(Window.partitionBy("station_id").orderBy("polled_at"))`, then `.filter(prev_bikes is not null)`.
- 3.3: `F.when((prev > 0) & (bikes == 0), "became_empty").when((prev == 0) & (bikes > 0), "no_longer_empty")`, then filter out the nulls.
- 3.4: on the events table, `lead("event")` and `lead("polled_at")` over the same window; keep `became_empty` followed by `no_longer_empty`; difference of two timestamps cast to `long` is in seconds.
- 3.5: one row per distinct `polled_at`; the window has no `partitionBy`: Spark warns you, read the warning. Keep a column named `gap_minutes`.
- 3.6: `with_prev.filter(F.abs(F.col("bikes") - F.col("prev_bikes")) >= 10)`, then `groupBy` the time of day, `count`, most frequent first; `truck_time` = the first `"HH:mm"`.
</details>

**Questions** (answer in `my_answers.py`):
- **Q3.1** (step 3.5) What does the warning `No Partition Defined for Window operation!` mean? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q3.2** (step 3.5) What are the two holes of about 10 minutes? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q3.3** (step 3.3) A station became empty *during* the 85-minute outage: what does your events table show? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q3.4 ★** (step 3.6) What happens at the time of day you found? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*

Then:
```bash
python check_results.py 3
```
→ `Part 3: 7 / 7 checks right · 0 wrong, 0 not done yet · ★ optional: 3 / 3` and `Part 3: 100% right · ✓ done, go to Part 4`.

## Part 4 — What did Spark just do? (10 min, `part4_understand.py`)
In this part we read what Spark really did for the "top empty stations" query: the plan, the shuffle, the tasks, the cache. Nothing to code: run the script, read the output and the Spark UI, answer Q4.1–Q4.6 in `my_answers.py`. The course deck explains each notion: reading a plan (slides 29–30 "ConcepTest" + "Reading a plan"), partitions and tasks (slide 12 "Vocabulary", 31 "Partitions"), partitioning on disk (slide 32 "Partitioning on disk"), cache (slide 34 "cache() · when it pays", after the vote of slide 33), the Spark UI (slide 40 "Spark UI · a reading path").
```bash
python part4_understand.py
```

**4a · Read the plan.**
We look for three places in the plan Spark prints: where it reads the files, where it joins, and where rows travel between machines. The **physical plan** is the list of steps Spark will really run, printed by `explain()`; read it from the bottom up. An **`Exchange hashpartitioning`** node is a **shuffle**: rows are regrouped by key across partitions. **`PushedFilters`** are filters handed to the Parquet reader, and **`PartitionFilters`** are filters on the `date=` folders, so whole folders are skipped.

Read the `== Physical Plan ==` the script prints. Then, in the script, add `.filter("date = '2026-11-16'")` before the join in `top_query()`, run again and compare.

You should see lines with `FileScan parquet`, `BroadcastHashJoin`, `Exchange hashpartitioning(...)`, `HashAggregate` and `TakeOrderedAndProject`, and after your filter a non-empty `PartitionFilters: [...]` on the scan line. Answer **Q4.1**, **Q4.2**, **Q4.3**.

**4b · Partitions, stages and tasks.**
Now we link the number of files of the fmt table to the number of tasks Spark runs. A **partition** is one slice of the data, handled by one **task**; a **stage** is a group of tasks that run without a shuffle in between; and **`spark.sql.shuffle.partitions`** sets the number of partitions after a shuffle (8 in this lab, 200 by default).

Read the two `partitions…` lines. When the script stops and waits for Enter, open http://localhost:4040 → **Jobs** → the jobs named `1st run, run 1` → their stages.

You should see `partitions of the Parquet read: …` (Q4.4), `shuffle partitions setting   : 8` and `1st run (no cache, includes warm-up)  : …s`. In the UI this one query is 3 jobs, and the last one shows a stage as *skipped*: its result was already computed by the job before.

**4c · Cache: does it pay here?**
We measure what `cache()` gives on this small query. The 1st run pays the warm-up of Java, and the next runs still speed up a little, so the script takes the **median of 5 runs** and measures "no cache" twice: before and after the cache. To **cache** a DataFrame is to keep it in memory after the first action that computes it; the **Storage** tab of the Spark UI shows its size.

While the script waits, open the **Storage** tab and read the size of the cached table. Then press Enter in the terminal, and compare `with cache` with `no cache, after`: Java is about as warm in both, so the cache is the only difference left. Answer **Q4.5**.

You should see one table in the Storage tab (2 partitions, 100% cached), then `with cache (median of 5 runs)         : …s` close to `no cache, after (median of 5 runs)    : …s` (times vary from one laptop to another).

**4d ★ · A case where the cache pays.**
The end of the script asks three questions, one after the other, on a DataFrame that is costly to rebuild (Part 1 in a nutshell: read all the JSON, explode, deduplicate, join). Wait ≈ 20 s, read the four `3 questions, …` lines, and count in the Jobs tab how many jobs scan the JSON files in each round. Answer **Q4.6 ★**, then press Enter in the terminal to stop Spark.

You should see four lines `3 questions, no cache, 1st round …`, `… no cache, 2nd round …`, `… cached, 1st round …`, `… cached, 2nd round …`: the cached rounds are clearly faster.

- **Q4.1** Which step creates the `Exchange hashpartitioning` node, the shuffle? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q4.2** What does `PushedFilters` mean? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q4.3** Add `.filter("date = '2026-11-16'")` and run `explain()` again: what changes? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q4.4** How many tasks run in the stage that reads the Parquet files?
  → *a whole number, digits only, no quotes, e.g. 1234*
- **Q4.5** Compared with the line **`no cache, after`** (not with the 1st run), what does the cache give? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q4.6 ★** (end of the file, ≈ 20 s more: three questions asked on the same costly DataFrame) Why does the cache pay there? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

Then:
```bash
python check_results.py 4
```
→ `Part 4: 5 / 5 checks right · 0 wrong, 0 not done yet · ★ optional: 1 / 1` and `Part 4: 100% right · ✓ done, go to Part 5`.

## Part 5 — Stretch (if you are done, `part5_stretch.py`)
Three open questions, all ★. The file has no template: write your own code (start each one by reading `fmt` with `spark = get_spark("part5")` and `spark.read.parquet(FMT_STATUS)`, imported from `common`).

> **You will need: a Python UDF and a time window (not in the course deck's main part).**
> ```python
> from pyspark.sql import types as T
> @F.udf(T.StringType())                                   # a Python function Spark calls once per row
> def level(bikes, capacity): return "empty" if bikes == 0 else "ok"
> df.withColumn("level", level("bikes", "capacity"))
> df.groupBy("station_id", F.window("polled_at", "1 hour")).agg(...)   # tumbling 1-hour windows: column window.start / window.end
> ```

**5a ★ · Parquet vs JSON.**
We measure what the columnar format changes. In a **columnar** format, the values of one column are stored together, so a query reads only the columns it needs. Count the rows of `data/raw` (JSON, read with `STATUS_SCHEMA` and flattened as in 1.3) and of `data/fmt` (Parquet), and time both with `time.time()`; then time `avg` of one column on each.

You should see two row counts (114,000 in JSON: duplicates and rejected rows included; 110,452 in `fmt`) and two times per question: Parquet wins, by far on `count()`, less on `avg` (example run: count 1.3 s vs 0.13 s, avg 0.4 s vs 0.3 s; your times differ). This answers **Q5.1 ★**.

**5b ★ · Python UDF vs built-in function.**
What does a Python function cost inside a Spark query? A **UDF** (user-defined function) is your own Python function, called by Spark once per row (box above), while a **built-in function** is a function of `pyspark.sql.functions`, run inside the JVM. Write a UDF that returns `"empty"` / `"low"` / `"ok"` / `"full"` from `bikes` and `capacity` (join `fmt` with the station information for the capacity), then the same with `F.when`, and compare their `explain()` and their time on all rows.

You should see one extra node in the UDF plan, whose name says that rows go to Python and back (that name is **Q5.2 ★**), and a longer time for the UDF.

**5c ★ · Preview of tomorrow: a one-hour tumbling window.**
Today, on files, you write the very `groupBy` you will write tomorrow on a stream. A **tumbling window** cuts time into fixed slots that do not overlap (10:00–11:00, 11:00–12:00…), and the **bikes returned** are the positive differences `bikes - prev_bikes` between two polls of a station (Part 3). On the renting stations (`filter("is_renting")`), compute the differences from `lag` as in 3.1, keep the positive ones, then `groupBy("station_id", F.window("polled_at", "1 hour"))` and sum them; sort by bikes returned (descending), then `station_id`.

You should see a table with a `window` column (`{start, end}`) and the sum; the `start` of the first row, as `"HH:MM"`, is **Q5.3 ★**.

- **Q5.1 ★** (a) Which format answers `count()` and `avg(one column)` faster, and why? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q5.2 ★** (b) Which node of the UDF plan (`explain()`) shows that rows travel to Python and back? (a name)
  → *the node name in quotes, as explain() prints it, without the "+-" and the "(n)" number, e.g. "HashAggregate"*
- **Q5.3 ★** (c) Sorted by bikes returned, at what time (`"HH:MM"`) does the top 1-hour window start?
  → *the window start in quotes, 24-hour "HH:MM" as printed in the `window` column, e.g. "17:30"*

Then the check of all parts:
```bash
python check_results.py
```
→ `Overall: 48 / 48 checks right · 0 wrong, 0 not done yet · ★ optional: 7 / 7` and `Overall: 100% right · ✓ done, …`.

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
- `Java gateway process exited`, `JAVA_GATEWAY_EXITED`, `UnsupportedClassVersionError`, `bad array subscript`: Java is missing or older than 17. Run the setup check and copy the `export JAVA_HOME=…` line it prints (box of the Setup section), or use route A (Docker):
  ```bash
  python check_env.py
  ```
- `PATH_NOT_FOUND` on `data/raw` (or `check_env.py` finds 0 JSON files): unzip the dataset inside this folder, so that `data/raw/` sits next to `LAB.md`.
- `Python worker failed`, Python version mismatch: use the same Python for `pip` and `python`:
  ```bash
  python -m pip install -r requirements.txt
  ```
- Windows: errors mentioning `winutils`, `HADOOP_HOME` or `NativeIO$Windows` when *writing* Parquet: you are on native Windows, which this lab does not support; use route A (Docker) or GitHub Codespaces (WSL 2 works too); still failing, tell the teacher.
- The Spark UI is on **4041** (or 4042…) instead of 4040: another script is still running (Part 0 and Part 4 wait for Enter). Press Enter there, or open the port printed at the start of your script.
- A huge one-line `{"ts": ..., "level": "ERROR", ...}` message before the traceback: that is Spark 4 logging your error. Read the **last lines** of the traceback: `[ERROR_CLASS] Cannot resolve ...` says what is wrong.
- `check_results.py` shows ✗ *not done yet*: that step was not run yet (or your script stopped before it); ✗ *not answered yet*: the id is still `None` in `my_answers.py`. `my_answers.py cannot be read`: a typo in that file (a missing comma or quote): fix the line it names.
- To start a part again from zero: run its script again (the tables are overwritten); delete `data/lab_results.json` to forget every recorded step.
- `check_env.py` says your Java is older than 17 or your Python older than 3.11 and you cannot upgrade: install the older Spark line instead (works with Java 8/11/17 and Python 3.9+; tested with Python 3.9, 3.10 and 3.11 and Java 11), then run the setup check again:
  ```bash
  python -m pip install "pyspark==3.5.*" "pandas>=2.2,<3" "pyarrow>=18"
  python check_env.py
  ```
- `externally-managed-environment` when you run `pip install`: you are not in the venv. Activate it (`source .venv/bin/activate`) and try again:
  ```bash
  source .venv/bin/activate
  ```
- Out of memory (`java.lang.OutOfMemoryError` or the machine swapping): make sure only one lab script runs at a time (a script still waiting for Enter keeps its Spark driver alive: press Enter or Ctrl+C there), close other heavy apps, and end each script with `spark.stop()`. Closing a Spark UI browser tab frees nothing in Spark. Still failing: tell the teacher.
