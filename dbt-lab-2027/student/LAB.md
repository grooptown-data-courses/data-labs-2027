# Lab — dbt: from raw Vélib' polls to tested marts (DuckDB)

**Day 2 afternoon, 3 h.** Yesterday you cleaned the Vélib' feed with PySpark. Today the same data has been
**loaded as-is** into a warehouse by an EL tool (Extract + Load). Your job is the **T of ELT**: transform it *inside
the warehouse*, with SQL, using **dbt** — versioned, tested and documented.

At the end you will have built:

```text
landing (raw, as loaded)  ──►  staging (clean names, types, no duplicates)  ──►  intermediate (business rules)
                                                                                    │
                     marts:  dim_stations · fct_station_status · rejected_station_status
                             mart_station_hourly · mart_network_rhythm   (+ the open task)
```

and your numbers will be **exactly the Day 1 numbers** (same data, same rules, other tool). *Not at Rodez? You did
not do the Day 1 PySpark lab: "Day 1 numbers" below = the reference numbers of the PySpark version of this lab, same
data and rules; you can skip the comparisons.* *Telecom Paris (25/01): you did not do a PySpark lab either; today =
Parts 0–2 on DuckDB, Parts 3–4 are optional project work.*

**Warehouse:** DuckDB, a database in one file (`velib.duckdb`), nothing to install besides Python packages,
no account, no network once installed. The same project runs on BigQuery by changing one line: **if your teacher
runs today's lab on BigQuery** (the teacher's Google Cloud project, one dataset per student), follow box **0.6** and
use the BigQuery commands of the checkpoints; everything else in this text is identical.

**How the lab works:**

| Part | What you do | Time |
|---|---|---|
| 0 | Set up and check your environment | 15 min |
| 1 | **Worked example**: read and run a project that already works; learn the commands; see the data in DuckDB | 55 min |
| 2 | **Completion**: fill the blanks (`____`) of 5 steps; each step has a checkpoint | 55 min |
| 3 | **Open task**: build something on your own (choose A, B or C) | 25 min |
| 4 | **Production patterns** (ISEP, or Rodez groups that finished Part 3): a live feed in 3 batches, incremental models, a snapshot, freshness, a contract | 45 min |
| — | Exit ticket | 5 min |

**You will be able to:** **explain** what dbt reads (sources) and what it builds, and **read** the compiled SQL and the lineage (Part 1) · **write** intermediate and mart models linked with `ref()` and **predict** the DAG (Part 2) · **protect** a model with data tests and a quarantine table, and say what each test catches (Step 2.3) · **build** something on your own with a model, a test or a unit test (Part 3) · *(Part 4)* **choose** an incremental materialization, a snapshot or a contract for a feed that keeps arriving. Checked by `check.py` after each step and the exit ticket (mapping to activities and checks: `review/05-alignment-map.md`).

**Checkpoints: every step and every question is checked.** After each step, run **`python ../check.py`** (from
`velib_dbt/`; one part only: `python ../check.py 2`; on BigQuery: `python ../check.py --target bigquery`). For each
step it prints a green **✓** or a red **✗ with a hint**, then `Part N: x / y (z%)` and an overall line. It only
**reads** your warehouse, your project files and your answers. Do not move on with a ✗ on a step.

**Questions** (ids `Q1.1`, `Q1.2`…): write your answer in **`my_answers.py`** (in `student/`: a number, a letter for
the multiple choices, or a command); `check.py` says right or wrong. The **explained answers** are in
[`ANSWERS.md`](ANSWERS.md): open one only after you tried. **See your data:** [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md)
(the DuckDB UI in your browser, from step 1.3 on).

> Conventions: commands are run **from the `velib_dbt/` folder** unless stated. Commands are for macOS/Linux;
> Windows variants are given in a comment when they differ. If a command fails, read the **last** lines of the error first.

---

## Part 0 — Setup (15 min)

**0.1 Create a virtual environment** (in the `student/` folder of the lab kit). Python **3.10 to 3.14** (3.12 is best;
3.9 does **not** work: dbt 1.12 needs 3.10+). Check with `python3 --version`. **macOS:** the stock `/usr/bin/python3` is 3.9 and pip then fails with "No matching distribution found"; install a newer Python with Homebrew (`brew install python@3.12`, then use `python3.12`) or the installer from python.org, and create the venv with that interpreter (`python3.12 -m venv .venv`).

**Python first**: check the version and create the venv *before* any `pip install`:
```bash
cd student
python3 --version                                   # must print 3.10 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 10) else 'TOO OLD: delete .venv, recreate it with python3.12'); sys.exit(v < (3, 10))"
```
(Windows cmd instead of PowerShell: `.venv\Scripts\activate.bat`.)

**0.2 Install the pinned packages** (dbt-core, the DuckDB adapter, DuckDB):

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
which dbt                     # must end with .venv/bin/dbt   (Windows: where.exe dbt → first line ends with .venv\Scripts\dbt.exe)
```

`which dbt` printed something else? Your shell remembers an older path: run `hash -r` (zsh also: `rehash`) and
`which dbt` again (box below).

> **No network, or `pip install` fails on `dbt-core-experimental-parser` (github.com blocked)?** Ask your teacher for
> the **offline wheelhouse** of your system (`wheelhouse-<system>-py3.12.zip`: macos-arm64, macos-x86_64,
> linux-x86_64, windows-x86_64; ≈ 100 MB; your venv must be **Python 3.12**). Unzip it into `student/`, then:
> `python -m pip install --no-index --find-links wheelhouse-<system>-py3.12 -r requirements.txt`
> (nothing is downloaded). For `dbt deps`, use the shipped zip (box of 0.5).

> **Another `dbt` answers?** If `which dbt` prints anything else (a global `/Library/Frameworks/…/bin/dbt`, another
> project's venv), your shell runs the wrong dbt and it fails with errors that say nothing about the cause (e.g.
> `No module named dbt_semantic_interfaces`). Activate the venv **in this terminal** (`source .venv/bin/activate`),
> run `hash -r` (zsh and bash remember old command paths; zsh: `rehash` does the same), and check `which dbt` again. Still wrong? Call the venv's
> dbt by its path: `.venv/bin/dbt debug` (from `velib_dbt/`: `../.venv/bin/dbt debug`). `check_env.py` checks it too.

**0.3 Pre-flight check.** Must end with `READY`:

```bash
python check_env.py
```

**0.4 Profile.** dbt reads *how to connect* from `profiles.yml` (kept out of git: on a real project it holds
connection details). Copy the example, then open it and read it:

```bash
cd velib_dbt
cp profiles.yml.example profiles.yml          # Windows: copy profiles.yml.example profiles.yml
```

Two *targets* are defined: `duckdb` (the default, `target: duckdb`) and `bigquery`. Use `duckdb` unless your
teacher says "BigQuery" (then see 0.6).

**0.5 Connection test and packages:**

```bash
dbt debug          # last line: "All checks passed!"
dbt deps           # installs dbt_utils (a package of ready-made tests and macros) into dbt_packages/
```

> `dbt deps` downloads from hub.getdbt.com and github.com. If it hangs or fails (proxy, blocked site), use the copy
> shipped with the kit instead, from `velib_dbt/`: `python -m zipfile -e ../dbt_packages-offline.zip .` (any OS; on
> Windows you can also "Extract all" into `velib_dbt/`). It creates `dbt_packages/dbt_utils/`; then skip `dbt deps`.

> dbt first prints a banner saying *"dbt v2 is available … This is dbt Core v1"*: normal, we use dbt Core 1.12 on
> purpose (stable, pip-installable). Ignore it.

**0.6 Only if your teacher says "BigQuery".** You log in with **your own Google account** (the address you sent
before the course); never a key file. Your teacher gives you your dataset name: `dbt_<your name>`, or your pair's `grp_<group>_work` when you work in pairs.

```bash
python -m pip install dbt-bigquery==1.12.4        # in the same venv (already there with the Rodez requirements file)
gcloud auth application-default login             # a browser opens: sign in with YOUR Google account
export DBT_STUDENT_DATASET=dbt_<your name>        # PowerShell: $env:DBT_STUDENT_DATASET="dbt_<your name>"
dbt debug --target bigquery                       # "All checks passed!"
```

Then add `--target bigquery` to **every** `dbt` command of this text (`dbt build --target bigquery`,
`dbt show --target bigquery …`), or set `target: bigquery` at the top of your `profiles.yml`. Checkpoints:
`python ../check.py --target bigquery` (same expected numbers as on DuckDB; it only reads your dataset).
The landing data are tables in `grooptown-dbt-tp.velib_landing` (read-only), not Parquet files. Blocked for more than
10 minutes? Go back to DuckDB (`--target duckdb`, nothing to log in) and tell your teacher.
**Part 4 runs on DuckDB only** (the live feed writes local files): switch back with `--target duckdb` for Part 4.

✅ **Checkpoint 0:** `check_env.py` says READY, `dbt debug` says *All checks passed!* (with `--target bigquery` if
you use BigQuery). Then, from `velib_dbt/`:

```bash
python ../check.py 0          # Part 0: 5 / 5 (100%)
```

---

## Part 1 — Worked example: a project that already works (55 min)

Read before you type. The goal of Part 1 is to understand **what each file is for** and **what each command does**.

### 1.1 Tour of the project (10 min)

```text
velib_dbt/
├── dbt_project.yml          the project: name, folders, default materializations (view / table) per folder
├── profiles.yml             where to connect (you made it in 0.4)
├── packages.yml             dependencies (dbt_utils)
├── data/landing/*.parquet   the raw tables loaded by the EL tool (DuckDB reads them in place)
├── seeds/hour_bands.csv     a small CSV that dbt loads as a table (business names of the hours)
├── macros/                  reusable SQL snippets (Jinja): epoch_to_paris_time
├── models/staging/          sources + 1 model per source table: rename, cast, deduplicate. Nothing else.
├── models/intermediate/     business rules (the reject reasons)
├── models/marts/            what the business uses: dimension, fact, quarantine, aggregates
├── tests/                   singular tests: SQL that returns the BAD rows
└── analyses/                SQL compiled by dbt but never built (ad-hoc questions)
```

Open `dbt_project.yml`: find where it says that staging models are **views** and marts are **tables**.

**Question Q1.1** (in `my_answers.py`): why is it reasonable for staging to be views and marts to be tables?

### 1.2 Sources: what dbt reads but does not build (10 min)

Open `models/staging/_velib_landing__sources.yml`.

- A **source** is a table that someone else loaded. In SQL you write `{{ source('velib_landing', 'station_status') }}`,
  never the physical name: dbt resolves it per target (a Parquet file on DuckDB, a table on BigQuery).
- The source has **tests**: `not_null` on some columns, and a `unique_combination_of_columns` on
  `(station_id, feed_last_updated)` with `severity: warn`.

**Question Q1.2 (predict before you run!):** yesterday you found that some polls were delivered twice (`*_retry.json`
files). How many rows do you expect the uniqueness test to flag? Write your guess on paper; after step 1.3, write the
number the test really reported in `my_answers.py`.

Now open `models/staging/stg_station_status.sql` and `macros/epoch_to_paris_time.sql`. Note:

- every column is renamed to a clear name (`num_bikes_available` → `bikes`);
- epoch seconds become Paris local time through a **macro** (written once, used twice);
- duplicates are removed with `row_number() over (partition by station_id, polled_at_epoch …)` = 1.

### 1.3 Build the staging layer (10 min)

```bash
dbt seed                     # loads seeds/hour_bands.csv as a table
dbt build --select staging   # builds the staging models AND runs their tests (and the source tests)
```

Read the output: one line per model (`OK created sql view model …`) and per test (`PASS`, `WARN`, `FAIL`).

✅ **Checkpoint 1.3:** the uniqueness test on the source gives **`WARN 2400`** (were you right?): 2,400 duplicated
rows in the landing layer, which staging removes. Everything else is `PASS`.

Now build **everything that is enabled** (staging + the dimension `dim_stations`, which Part 2 needs):

```bash
dbt build                    # last line: PASS=22 WARN=1 ERROR=0
python ../check.py 1
```

Expected: ✓ on `seed hour_bands loaded (24 rows)`, `source uniqueness test: WARN 2400`,
`stg_station_status: 111600 rows, first poll in Paris time` (= `2026-11-16 00:00:24`), `stg_station_information:
198 rows` and `dbt build: dim_stations built`; the later steps of Part 1 are still ✗ (not done yet).

👀 **Your tables exist now: look at them.** [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md) shows how to open `velib.duckdb` in
the DuckDB UI (`python ../view_db.py`, a web page on your laptop). You use it in step 1.6.

### 1.4 Look at data and at compiled SQL (10 min)

```bash
dbt show --select stg_station_status --limit 5     # runs the model's query, shows 5 rows (builds nothing)
dbt compile --select stg_station_status            # turns Jinja into plain SQL
```

Open `target/compiled/velib_dbt/models/staging/stg_station_status.sql`: `{{ source(...) }}` became a Parquet path
and `{{ epoch_to_paris_time(...) }}` became `to_timestamp(...) at time zone 'Europe/Paris'`. **dbt is a SQL
compiler + an orchestrator**: the warehouse does all the work.

**Question Q1.4:** which `dbt` command would you use to *only* run the tests of staging, without rebuilding the models?
Write it in `my_answers.py` (in quotes), then try it.

### 1.5 Documentation and lineage (10 min)

```bash
dbt docs generate
dbt docs serve --port 8081          # opens http://localhost:8081; stop it with Ctrl+C
```

Click `stg_station_status`, then the **lineage graph** button (bottom right). Every description you saw in the YAML
files is there. **Stop `dbt docs serve` (Ctrl+C) before continuing**: while it runs you can still build, but other
tools may find the database file locked.

✅ **Checkpoint 1.5:** `python ../check.py 1` shows ✓ on `documentation generated`.

### 1.6 Look at your warehouse with your own eyes (8 min)

dbt told you *"OK created"*; now **see** what it created. Start the DuckDB UI (details and screenshots:
[`DUCKDB-VIEW.md`](DUCKDB-VIEW.md)):

```bash
python ../view_db.py          # opens http://localhost:4213 in your browser; Ctrl+C to stop
                              # no internet? python ../view_db.py --sql "SUMMARIZE stg_station_status"
```

In the left panel open **velib → main**: which names are **views**, which are **tables**? (compare with your answer
to Q1.1). Click `dim_stations`, then the column `capacity` in the column explorer. Then add a cell (`+`) and run
`SUMMARIZE stg_station_status`.

**Question Q1.6a:** in `stg_station_status`, what is the **smallest** value of `bikes`? **Question Q1.6b:** in
`dim_stations`, what is the **largest** station capacity? Write both numbers in `my_answers.py`, then
`python ../check.py 1`. (Q1.6a is a preview of Part 2: staging does not filter anything.)

<details><summary>Hint</summary>

`SUMMARIZE <table>` gives one line per column with its `min` and `max`. In the column explorer, clicking a numeric
column shows its histogram from min to max.
</details>

> ⚠ `view_db.py` opens a **copy** of `velib.duckdb`, so dbt keeps working. If you open the real file with another
> tool (DuckDB CLI, DBeaver): the staging views read `data/landing/*.parquet`, a path **relative to `velib_dbt/`**
> (open the tool from that folder, or you get *"No files found that match the pattern"*), and **close it before
> running dbt again** (one writer at a time). A DuckDB CLI must be the **same version** as the Python package
> (1.5.5): see [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md).

✅ **Checkpoint 1:** `python ../check.py 1` → `Part 1: 12 / 12 (100%)`.

---

## Part 2 — Completion: business rules and marts (55 min)

Each file of Part 2 starts with a line `{{ config(enabled = false) }}`: dbt ignores the model until you **delete
that line**. Fill the blanks `____`, delete the line, build, check. The rules are **the Day 1 rules** (PySpark lab,
step 1.6), in the same order:

1. station not in the reference data → `unknown_station`
2. bikes **or** docks below 0 → `negative_value`
3. bikes above the station capacity → `over_capacity`
4. otherwise the row is valid (`reject_reason` is NULL)

### Step 2.1 — Intermediate: flag every row (12 min)

File: `models/intermediate/int_station_status_checked.sql` (4 blanks).

```bash
dbt build --select int_station_status_checked
python ../check.py 2
```

✅ **Checkpoint 2.1:** ✓ `int_station_status_checked: no row lost, 3 reject reasons`: 111,600 rows (as many rows as
staging: **no row lost**) and reasons `{'negative_value': 18, 'over_capacity': 14, 'unknown_station': 1116}`.

<details><summary>Hint</summary>

If the row count is lower: what does an inner join do to a poll whose station is not in the reference table?
<details><summary>Still stuck after 3 minutes?</summary>

The reference table is `stg_station_information`, joined with a **left** join; the rules are a `case when … then …`
in the order of the list above: `stations.station_id is null`, then `polls.bikes < 0 or polls.docks < 0`, then
`polls.bikes > stations.capacity`.
</details>
</details>

### Step 2.2 — Fact and quarantine (8 min)

Files: `models/marts/fct_station_status.sql` and `models/marts/rejected_station_status.sql` (1 blank each).

```bash
dbt build --select fct_station_status rejected_station_status
python ../check.py 2
```

✅ **Checkpoint 2.2:** `fct_station_status` 110,452 rows, `rejected_station_status` 1,148 rows, and per day
`2026-11-16: 287 polls / 56808 rows`, `2026-11-17: 271 polls / 53644 rows`.

<details><summary>Hint</summary>

In SQL, `x = null` is never true: the operator for "is missing" is `is null` (and `is not null`).
</details>

### Step 2.3 — Tests: prove it (15 min)

**(a) Reconciliation test.** File: `tests/assert_no_row_lost.sql` (2 blanks). A **singular test** is a query that
returns the *bad* rows: the test passes when it returns **no rows**. Here: return a row when
`staged ≠ valid + rejected`.

**(b) Enable** the two other singular tests in `tests/` (delete their first line; nothing to fill). Read them: what
does each one check?

**(c) Generic tests in YAML.** In `models/marts/_marts__models.yml`, under the comment `STEP 2.3`, describe
`fct_station_status` and add these tests (copy the style of `dim_stations` above it):

| Where | Test |
|---|---|
| the model | `dbt_utils.unique_combination_of_columns` on `[station_id, polled_at_epoch]` |
| `station_id` | `not_null`, and `relationships` to `ref('dim_stations')` field `station_id` |
| `polled_at` | `not_null` |
| `bikes`, `docks` | `dbt_utils.accepted_range` with `min_value: 0` |

YAML syntax of a test with arguments (indentation matters, use spaces):

```yaml
  - name: fct_station_status
    description: Valid polls, one row per station and poll.
    data_tests:
      - dbt_utils.unique_combination_of_columns:
          arguments:
            combination_of_columns: [station_id, polled_at_epoch]
    columns:
      - name: station_id
        data_tests:
          - not_null
          - relationships:
              arguments:
                to: ref('dim_stations')
                field: station_id
      # ... polled_at, bikes, docks
```

```bash
dbt test --select fct_station_status rejected_station_status    # tests attached to these models
dbt test --select test_type:singular                            # the 3 singular tests
python ../check.py 2
```

✅ **Checkpoint 2.3:** everything `PASS`, and `check.py` shows ✓ on `2.3a` (it also runs your reconciliation test on a
sabotaged copy of the fact: it must catch it), `2.3b` and the two `2.3c` lines (it reads your YAML tests in
`target/manifest.json` and runs their compiled SQL).

<details><summary>Hint for the YAML (c)</summary>

`check.py` lists the tests it does not find. Indentation: `data_tests:` is at the same level as `columns:`
(model tests) or under `- name: station_id` (column tests); `arguments:` is indented under the test name. After a
change, `dbt test --select fct_station_status` again (dbt rewrites `target/manifest.json`).
</details>

Then **break it on purpose**: in `fct_station_status.sql`, temporarily replace your `where` with `where true`, run
`dbt build --select fct_station_status+` (the `+` = the model and everything downstream) and look at which tests fail
and why. Put your `where` back and rebuild (`dbt build --select fct_station_status+`).

**Question Q2.3a:** after your sabotage, how many rows does the `relationships` test on `station_id` report (the *N*
of `FAIL N`)? Which reject reason does that number remind you of?
**Question Q2.3b:** would it have been better to discover this in a dashboard? What is the cost of a test vs the cost
of a wrong number in a meeting?

### Step 2.4 — Hourly occupancy per station (5 min)

File: `models/marts/mart_station_hourly.sql`: nothing to fill. Read it (it is Day 1, Part 2, step 2.2 in SQL),
delete the first line, build.

```bash
dbt build --select mart_station_hourly
python ../check.py 2
```

✅ **Checkpoint 2.4:** `mart_station_hourly` 9,384 rows (station × day × hour) and 109,083 polls of renting known
stations.

### Step 2.5 — The rhythm of the network (15 min)

File: `models/marts/mart_network_rhythm.sql` (4 blanks): for each hour of the day, the share of renting stations
that are empty / full, with the business name of the hour (seed `hour_bands`).

```bash
dbt build --select mart_network_rhythm
python ../check.py 2
dbt show --select mart_network_rhythm --limit 24
```

✅ **Checkpoint 2.5:** 24 rows, every hour has a band, and the empty/full shares are **the Day 1 ones**
(`check.py` compares all 48 numbers). For example hour 9 (`morning_peak`): `empty_share 0.1019`,
`full_share 0.0588`.

<details><summary>Hint</summary>

Empty = no bike (`fct.bikes = 0`), full = no free dock (`fct.docks = 0`). `empty_share = round(avg(is_empty), 4)`
with `is_empty` a 0/1 number, grouped by `poll_hour`; the band comes from the seed: `ref('hour_bands')`.
</details>

Then enable the analysis `analyses/top_empty_stations.sql` (delete its first line) and run it:

```bash
dbt show --select top_empty_stations --limit 10
```

The top station must be **Victor Cousin - C…** with an empty share of about **0.229** (Day 1, step 2.3). `check.py`
runs the compiled analysis (`target/compiled/…/top_empty_stations.sql`) and checks it.

**Question Q2.5a:** at which hour is the network most often empty (a number from 0 to 23)? **Question Q2.5b:**
explain it with commuters' trips (multiple choice in `my_answers.py`).

### End of Part 2: the whole project

```bash
dbt build                     # seeds + models + tests, in dependency order
python ../check.py            # Parts 0-2: every line ✓
dbt docs generate             # then look at the full lineage graph (dbt docs serve --port 8081)
```

✅ **Checkpoint 2:** `Part 2: 14 / 14 (100%)`. Look at `rejected_station_status` and `mart_network_rhythm` in the
DuckDB UI too (restart `python ../view_db.py` to see the new tables).

---

## Part 3 — Open task (25 min): choose ONE

No blanks this time: create the files yourself, give them a YAML description and at least one test. `check.py 3`
checks the three options and keeps your best one (**one option done = Part 3 at 100%**).

**A. Empty-station events** (≈ Day 1 step 3.3, and the Kafka lab's exercise 3 as a batch job). Create
`models/marts/mart_station_empty_events.sql`: one row each time a **renting** station *becomes empty*
(previous poll > 0 bikes, this poll = 0) or *stops being empty*. Columns: `station_id`, `polled_at`, `event`
(`became_empty` / `no_longer_empty`). Tool: `lag(bikes) over (partition by station_id order by polled_at_epoch)`.
Add the model to `_marts__models.yml` with a description and an `accepted_values` test on `event`.
Build it (`dbt build --select mart_station_empty_events`), then `python ../check.py 3`.
**Expected:** `{'became_empty': 784, 'no_longer_empty': 770}` (the Kafka lab and Day 1 find the same 784 / 770),
and the `accepted_values` test PASS.

<details><summary>Hint (A)</summary>

Start from `fct_station_status` joined to `stg_station_information` (only `is_renting` stations), add
`lag(bikes) over (…) as prev_bikes` in a CTE, then keep the rows where `prev_bikes > 0 and bikes = 0`
(became_empty) or `prev_bikes = 0 and bikes > 0` (no_longer_empty). The first poll of a station has no previous
one: `prev_bikes` is null, the row is dropped.
</details>

**B. A data-quality warning: holes in the feed.** The feed is polled every 5 minutes. Write a singular test
`tests/warn_feed_gaps.sql` that returns each poll that comes **more than 7.5 minutes** after the previous one,
with the gap in minutes. Some holes are real, so the test must **warn**, not fail: start the file with
`{{ config(severity = 'warn') }}`. Run `dbt test --select warn_feed_gaps`, then `python ../check.py 3`.
**Expected:** `WARN 3`, three rows with gaps of **10.0, 85.0 and 9.9** minutes (put the gap in minutes in a column).
**Question Q3B:** where do the 3 holes come from (multiple choice in `my_answers.py`)?

<details><summary>Hint (B)</summary>

One row per poll first (`select distinct polled_at_epoch from fct_station_status`), then
`lag(polled_at_epoch) over (order by polled_at_epoch)`: no `partition by`, the feed is one sequence. Keep the rows
where the difference is above `7.5 * 60` seconds.
</details>

**C. A unit test.** Data tests check the *data*; **unit tests** check the *logic* on a few hand-written rows,
before any real data exists. In `models/intermediate/_intermediate__models.yml`, add a `unit_tests:` block for
`int_station_status_checked`: given 4 staged rows and 1 station of capacity 10, expect one row per reject reason
plus one valid row, **including an unknown station with a negative counter** (which reason wins?). Syntax:
<https://docs.getdbt.com/docs/build/unit-tests>. Run: `dbt test --select test_type:unit`, then `python ../check.py 3`.
**Expected:** the unit test PASS; `check.py` also reads your unit test in `target/manifest.json` (at least 4 input
rows, one expected row per reason plus a valid one, and the unknown-station-with-a-negative-counter trap).

<details><summary>Hint (C)</summary>

`given:` has two inputs, `ref('stg_station_status')` (rows with `station_id`, `bikes`, `docks`) and
`ref('stg_station_information')` (one row: `station_id: 1, capacity: 10`); `expect:` lists `station_id`, `bikes`,
`reject_reason` (write `null` for the valid row). Run it once with a wrong guess for the trap: dbt prints the diff.
</details>

**★ Going further** (if you finish early):
- declare an **exposure** (the morning dashboard of the operations team that reads `mart_network_rhythm`) and
  find it in the lineage graph: <https://docs.getdbt.com/docs/build/exposures> (`check.py 3` shows a ★ line for it);
- incremental models, snapshots, freshness and contracts: that is **Part 4** below;
- read `profiles.yml`: what would change to run the *same* project on BigQuery? (answer: only `--target bigquery`
  and a dataset; the SQL is written to work on both, and the macro `epoch_to_paris_time` has a BigQuery version).

---

## Part 4 — Production patterns: the feed keeps arriving (45 min)

Until now the landing was loaded **once**. In production the EL tool runs every few hours and **appends** what it
received, sometimes late, sometimes twice. Rebuilding everything at each delivery gets expensive. Part 4 shows the
four dbt features that deal with this: **incremental models**, **snapshots**, **source freshness** and **contracts**.

The script `live_feed.py` (in `student/`) plays the loader. It delivers the same polls as `data/landing/` in
**3 batches**, into `data/live/`, with two loader columns: `_batch_id` and `_loaded_at` (the UTC time of delivery):

| Batch | Polls delivered (Paris time) | The trap |
|---|---|---|
| 1 | Mon 16 Nov, except the "retry" file of 23:40 | — |
| 2 | Tue 17 Nov 00:00–11:59, except 08:00–08:59 + the 16 Nov 23:40 retry file | a **late duplicate** |
| 3 | Tue 17 Nov 12:00–23:59 + the missed 08:00–08:59 polls | **late-arriving** data, older than what is loaded |

The station reference file is overwritten at each batch: in batch 2 station 6296 grows from 34 to 38 docks and
station 38060 is renamed; in batch 3 station 6296 goes to 36 docks and station 38407 disappears.

### 4.0 Switch Part 4 on (3 min)

In `dbt_project.yml`, set `part4_live: true` (last lines). Then deliver batch 1 and build:

```bash
python ../live_feed.py next                  # "Delivered batch 1: 58200 station_status rows"
dbt build --select live+ snap_stations       # the live models, their tests, and the snapshot
python ../check.py 4                         # Part 4 checkpoints, they know which batch you are at
```

Open `models/live/`: `stg_live_station_status` (a view on the batches), and two **incremental** models.
`live_feed.py status` shows what was delivered; `live_feed.py reset` starts again (then delete `velib.duckdb`, and
replay with a full `dbt build` after each batch: deleting the file also deletes your Part 1–3 tables).

### 4.1 Incremental models: naive vs robust (15 min)

An incremental model is a table that dbt **does not rebuild**: at each run it selects only the new rows
(`{% if is_incremental() %} … {% endif %}`) and adds them to the existing table (`{{ this }}`).
Compare the two models:

| | `live_polls_naive.sql` | `live_polls.sql` |
|---|---|---|
| new rows = | `polled_at_epoch > max(polled_at_epoch)` (**event** time) | `loaded_at > max(loaded_at)` (**load** time) |
| strategy | `append` (insert) | `merge` on `unique_key = [station_id, polled_at_epoch]` |

**Predict before you run:** after batch 2 and after batch 3, will each model have the right number of rows
(= the distinct polls delivered)? Write your prediction, then:

```bash
python ../live_feed.py next && dbt build --select live+ snap_stations && python ../check.py 4    # batch 2
python ../live_feed.py next && dbt build --select live+ snap_stations && python ../check.py 4    # batch 3
```

✅ **Checkpoint 4.1:** after batch 3, `live_polls` = **111,600** rows, `live_polls_naive` = **109,200**, and the test
`warn_live_polls_naive_incomplete` says `WARN 1`. Before batch 3, `check.py 4` says "right so far (batch N of 3)".

**Questions Q4.1a–c** (in `my_answers.py`): (a) which 2,400 polls did the naive model miss, and why? (b) In
`live_polls.sql`, remove `unique_key` (and set `incremental_strategy = 'append'`), `live_feed.py reset`, delete
`velib.duckdb`, replay batches 1 and 2: the uniqueness test on `live_polls` fails; how many rows does it report
(the *N* of `FAIL N`), and why? **Put the file back afterwards** (reset, delete `velib.duckdb`, replay the
3 batches): `check.py` checks the file. (c) A full rebuild (`dbt build --full-refresh`) would be correct too: why
don't we always do that?

### 4.2 Snapshot: keep the history of a table that is overwritten (10 min)

`station_information` is **overwritten** at each delivery: yesterday's capacity is lost. A **snapshot** keeps it:
at each run dbt compares the current rows with the last known version and closes / opens versions
(*slowly changing dimension type 2*). Read `snapshots/snap_stations.yml` (`strategy: check` on `name` and
`capacity`, `hard_deletes: invalidate`). The snapshot ran in every `dbt build` above. Look at the result:

```bash
dbt show --limit 10 --inline "select station_id, name, capacity, dbt_valid_from, dbt_valid_to
                   from {{ ref('snap_stations') }} where station_id in (6296, 38060, 38407)
                   order by station_id, dbt_valid_from"
```

(The snapshot keeps the columns of the **source**: `name`, not `station_name`. `dbt_valid_from` is the time the
snapshot *ran*, not a business date: with `strategy: check` dbt cannot know when the change really happened.)

✅ **Checkpoint 4.2:** 201 rows, 197 current (`dbt_valid_to is null`), and station 6296 has the capacity history
34 → 38 → 36 (`check.py 4` checks it).

**Question Q4.2:** what happens to the history if nobody runs the snapshot between batch 2 and batch 3? Why is a
snapshot a *source of truth* that you must back up, unlike a model?

### 4.3 Source freshness: is the loader still alive? (7 min)

`models/live/_velib_live__sources.yml` declares `loaded_at_field: _loaded_at` and a `freshness` rule (warn after
6 hours, error after 24 hours). Run:

```bash
dbt source freshness            # PASS: the last batch was loaded a few minutes ago
```

Now simulate a loader that stopped: `live_feed.py reset`, delete `velib.duckdb`, then deliver batch 1 as if it had
been loaded 30 hours ago and run the check again:

```bash
python ../live_feed.py reset
python ../live_feed.py next --hours-ago 30
dbt source freshness            # ERROR STALE (30 h > 24 h)
```

**Question Q4.3a:** what did `dbt source freshness` say for the batch loaded "30 hours ago"? **Question Q4.3b:**
freshness checks the **load** time, not the time of the polls (which are from November 2026). Why is that the right
choice? Where would you run this command in production (and how often)?
Then go back to a normal state: `python ../live_feed.py reset`, delete `velib.duckdb`, then replay the 3 batches
(`next` without `--hours-ago`) with a **full** build after each one (deleting `velib.duckdb` also deleted your
Part 1–3 tables: `dbt build` rebuilds them, ≈ 10 s per batch):

```bash
for i in 1 2 3; do python ../live_feed.py next && dbt build; done
# PowerShell: 1..3 | % { python ../live_feed.py next; dbt build }
python ../check.py            # Parts 0-3 and 4.1, 4.2 back to ✓
```

### 4.4 Contract: a promise to the consumers of `dim_stations` (10 min)

Dashboards and other teams read `dim_stations`. A **model contract** makes its shape a promise: dbt checks the
column names and types **before** building, and refuses to build if the SQL does not match. In
`models/marts/_marts__models.yml`, under `- name: dim_stations`, add:

```yaml
    config:
      contract:
        enforced: true
```

and a `data_type` to **every** column of the table: `station_id: bigint` (also add
`constraints: [{type: not_null}]`), `capacity: integer`, and the 4 columns not listed yet in the YAML:
`station_code: varchar`, `station_name: varchar`, `lat: double`, `lon: double` (a contract with a missing column fails).
Run `dbt build --select dim_stations`: it must pass. Now **break the promise**: in `dim_stations.sql`, write
`cast(capacity as varchar) as capacity`, and run it again.

✅ **Checkpoint 4.4:** the build fails **before** creating the table, with a *data type mismatch* on `capacity`
(`VARCHAR` vs `INTEGER`). Put the SQL back, `dbt build --select dim_stations`, then `python ../check.py 4`: it reads
your contract in `target/manifest.json` and checks that `capacity` is an INTEGER again in the warehouse.

**Question Q4.4a:** what did dbt say when you built the broken `dim_stations`? **Question Q4.4b:** a test would also
have caught a wrong type, so what does a contract give you that a test does not? (Hint: *when* does each one run,
and what is in the table when it fails?)

✅ **Checkpoint 4:** `python ../check.py 4` → `Part 4: 14 / 14 (100%)`.

> **About the engine.** You use **dbt Core 1.12** (Apache 2.0, the 1.x line; 1.13, announced as the last 1.x minor, was still a release candidate in November 2026). The current
> generation, **dbt v2**, ran this lab's starter project unchanged in our tests, but in November 2026 (v2.0.13) its
> DuckDB support still failed on contracts and microbatch models: that is why the lab stays on 1.12.

---

## Exit ticket (5 min, on paper or in the form given by the teacher)

*Not checked by `check.py`: these are your own words, for the teacher. Run `python ../check.py` one last time and
note your overall %.*

1. In one sentence: what is the difference between a **source**, a **model** and a **seed**?
2. Why do we keep rejected rows in a quarantine table instead of just filtering them out?
3. Name one thing dbt gave you today that your Day 1 PySpark script did not have. *(ISEP / Telecom: … that a
   folder of hand-written SQL scripts run by a cron job would not have.)*
4. One thing that is still unclear.

---

## Help

| Symptom | Fix |
|---|---|
| `dbt: command not found` | the venv is not active: `source .venv/bin/activate` (Windows: `.venv\Scripts\Activate.ps1`) |
| `No module named dbt_semantic_interfaces` (or another odd import error) from `dbt` | the wrong dbt runs (global install, other venv): `which dbt` must end with `.venv/bin/dbt`; activate the venv in this terminal, `hash -r`, or call `.venv/bin/dbt` by its path (0.2) |
| `Could not find profile named 'velib_dbt'` | you are not in `velib_dbt/`, or `profiles.yml` was not copied (0.4) |
| `dbt_utils.… is undefined` / `'dbt_utils' is undefined` | run `dbt deps` (offline: unzip `../dbt_packages-offline.zip`, see 0.5) |
| `IO Error: Could not set lock on file "velib.duckdb"` | another program has the file open (DBeaver, DuckDB CLI, `duckdb -ui`, a Python shell): close it. To look at the data while dbt builds, use `python ../view_db.py` (it opens a copy) |
| `No files found that match the pattern "data/landing/…"` | you query `velib.duckdb` from another folder: run from `velib_dbt/` |
| A model does not appear in the output | its first line `{{ config(enabled = false) }}` is still there |
| `Parser Error: syntax error at or near "____"` | a blank is not filled |
| YAML error (`mapping values are not allowed here`, …) | indentation: spaces only, align with the lines above |
| ✗ in `check.py` | read the hint under it; rebuild with `dbt build --select <model>+` after a fix, then run `check.py` again |
| `check.py`: `velib.duckdb is locked` | dbt is still running, or a tool opened the file for writing: wait or close it (`view_db.py` never locks) |
| `check.py`: `not answered yet` | write your answer in `student/my_answers.py` (a number, a letter in quotes, or a command in quotes) |
| `check.py`: `no target/manifest.json yet` | run any dbt command in `velib_dbt/` first (`dbt build`) |
| `live_polls` / `snap_stations` not built, or `Required var 'part4_live'` | Part 4: set `part4_live: true` in `dbt_project.yml`, then `python ../live_feed.py next` |
| `No files found that match the pattern "data/live/…"` | Part 4 is on but no batch was delivered: `python ../live_feed.py next` |
| Part 4 numbers are wrong after an experiment | start again: `python ../live_feed.py reset`, delete `velib.duckdb`, then replay the batches one by one |
| `[FAIL] snap_rows` | the snapshot must run after **each** batch; a skipped batch is a lost version: reset and replay |
