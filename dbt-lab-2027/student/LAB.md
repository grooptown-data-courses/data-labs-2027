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
| 3 | **Open task**: build something on your own from a skeleton with blanks (choose A, B or C) | 25 min |
| 4 | **Production patterns** (ISEP, or Rodez groups that finished Part 3): a live feed in 3 batches, incremental models, a snapshot, freshness, a contract | 45 min |
| — | Exit ticket | 5 min |

**You will be able to:** **explain** what dbt reads (sources) and what it builds, and **read** the compiled SQL and the lineage (Part 1) · **write** intermediate and mart models linked with `ref()` and **predict** the DAG (Part 2) · **protect** a model with data tests and a quarantine table, and say what each test catches (Step 2.3) · **build** something on your own with a model, a test or a unit test (Part 3) · *(Part 4)* **choose** an incremental materialization, a snapshot or a contract for a feed that keeps arriving. Checked by `check.py` after each step and the exit ticket (mapping to activities and checks: `review/05-alignment-map.md`).

**Checkpoints: every step and every question is checked.** After each step, run the checker (from
`velib_dbt/`; one part only: add its number, e.g. `check.py 2`; on BigQuery: add `--target bigquery`):
```bash
python ../check.py
```
For each step it prints a green **✓** or a red **✗ with a hint**, then `Part N: x / y checks right` and, on the next line,
`Part N: z% right · ✓ done` or `✗ not done yet` (right checks only), and the same two lines overall. It only
**reads** your warehouse, your project files and your answers. Do not move on with a ✗ on a step.

**Questions** (ids `Q1.1`, `Q1.2`…): write your answer in **`my_answers.py`** (in `student/`); `check.py` says right
or wrong. Every question says its **answer format** (here and on its line in `my_answers.py`, after `→`); there are
only three: **one letter in quotes** for a multiple choice (`"c"`), **a whole number without quotes** (`1234`; `-7` if
negative), or **a dbt command in quotes** exactly as you would type it (`"dbt run --select marts"`). The **explained answers** are in
[`ANSWERS.md`](ANSWERS.md): open one only after you tried. **See your data:** [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md)
(the DuckDB UI in your browser, from step 1.3 on).

> Conventions: commands are run **from the `velib_dbt/` folder** unless stated. Commands are for macOS/Linux;
> Windows variants are given in their own `powershell` block when they differ. If a command fails, read the **last** lines of the error first.

---

## Part 0 — Setup (15 min)

> **Your laptop cannot do it?** Route 2 is **GitHub Codespaces**, in the browser, same commands and same check: on the page of the
> student repository, *Code > Codespaces > Create codespace on main*, then in its terminal:
>
> ```bash
> bash .devcontainer/setup_lab.sh dbt-lab-2027
> ```
>
> then the `cd` and `source` lines it prints (README of the student repository, §2; stop the codespace when you
> are done).

Each step below tells you in a few sentences what we do and why, defines every new word where it first appears,
gives the command to type, and says what you should see before you run the checker.

### 0.1 Python and a virtual environment

Before installing anything, we need a Python that dbt 1.12 accepts, inside a *virtual environment* (*venv*) of its
own: a private folder of Python packages for this lab (`student/.venv/`), so nothing clashes with other projects.
Work in the `student/` folder of the lab kit, with Python **3.10 to 3.14** (3.12 is best; 3.9 does **not** work: dbt
1.12 needs 3.10+). **macOS:** the stock `/usr/bin/python3` is 3.9 and pip then fails with "No matching distribution
found"; install a newer Python with Homebrew (or the installer from python.org), then create the venv with that
interpreter (`python3.12` instead of `python3` in the venv line below):
```bash
brew install python@3.12
```

**Python first**: check the version and create the venv *before* any `pip install`:
```bash
cd student
python3 --version                                   # must print 3.10 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv                               # older python3 as default? use: python3.12 -m venv .venv
source .venv/bin/activate
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 10) else 'TOO OLD: delete .venv, recreate it with python3.12'); sys.exit(v < (3, 10))"
```
**Windows (PowerShell)**: the same steps, with the `py` launcher that the python.org installer puts on Windows (no Python 3.12 yet? install it first with the first line):
```powershell
winget install Python.Python.3.12                   # only if py -3.12 --version below says it is not installed
cd student
py -3.12 --version                                  # must print Python 3.12.x
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1                          # your prompt now starts with (.venv)
```
If `Activate.ps1` stops with *running scripts is disabled on this system*, allow local scripts for your user once (no administrator needed, as the Python documentation of `venv` says), then activate again:
```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
.venv\Scripts\Activate.ps1
```
(Windows cmd instead of PowerShell: `.venv\Scripts\activate.bat`.)

You should see `Python 3.12.x OK` (or 3.10–3.14), and your prompt starts with `(.venv)`.

### 0.2 Install the pinned packages

Now we install exactly the versions this lab was tested with: dbt-core, DuckDB, and the *dbt adapter* for DuckDB, the
plug-in that lets dbt talk to one warehouse (`dbt-duckdb` here, `dbt-bigquery` for BigQuery); your SQL models stay the
same whatever the adapter. The packages are *pinned*: `requirements.txt` gives one exact version per package (`==`),
so everyone gets the same tool. Install them and check which `dbt` your shell finds:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
which dbt                     # must end with .venv/bin/dbt
```
On Windows (PowerShell), the last line is:
```powershell
where.exe dbt                 # the first line must end with .venv\Scripts\dbt.exe
```

`which dbt` printed something else? Your shell remembers an older path: run `hash -r` (zsh also: `rehash`) and
`which dbt` again (box below).

> **No network, or `pip install` fails on `dbt-core-experimental-parser` (github.com blocked)?** Ask your teacher for
> the **offline wheelhouse** of your system (`wheelhouse-<system>-py3.12.zip`: macos-arm64, macos-x86_64,
> linux-x86_64, windows-x86_64; ≈ 100 MB; your venv must be **Python 3.12**). Unzip it into `student/`, then
> (nothing is downloaded; write your system's name in place of `<system>`):
> ```bash
> python -m pip install --no-index --find-links wheelhouse-<system>-py3.12 -r requirements.txt
> ```
> For `dbt deps`, use the shipped zip (box of 0.5).

> **Another `dbt` answers?** If `which dbt` prints anything else (a global `/Library/Frameworks/…/bin/dbt`, another
> project's venv), your shell runs the wrong dbt and it fails with errors that say nothing about the cause (e.g.
> `No module named dbt_semantic_interfaces`). Activate the venv **in this terminal**, make the shell forget old
> command paths (zsh and bash remember them; zsh: `rehash` does the same), and check again:
> ```bash
> source .venv/bin/activate
> hash -r
> which dbt
> ```
> Still wrong? Call the venv's dbt by its path (from `velib_dbt/`: `../.venv/bin/dbt debug`). `check_env.py` checks it too.
> ```bash
> .venv/bin/dbt debug
> ```

You should see pip end with `Successfully installed … dbt-core-1.12.7 … dbt-duckdb-…`, and `which dbt` end
with `.venv/bin/dbt`.

### 0.3 Pre-flight check

Rather than lose time on an odd error later, let a script check Python, the packages and the `dbt` on your PATH for
you:

```bash
python check_env.py
```

You should see one line per check and a last line that starts with **`READY`** (`READY (0 warning(s)). Next: cd velib_dbt, then dbt debug.`). A `FAIL` line names what to fix; the last line is then `NOT READY`.

**At home, a few days before the lab**, also open the DuckDB UI once, the web page you use in step 1.6 to look at your
tables: its first start downloads about 100 MB, too slow for a whole class on one Wi-Fi.
```bash
python view_db.py --first-start
```
You should see `READY` in the terminal and, in your browser, a small demo table `it_works` on the left. Stop it with
Ctrl+C.

### 0.4 Profile: where dbt connects

dbt must know which warehouse to use (here the DuckDB file `velib.duckdb`), but connection details do not belong in
the project. They live in the *profile* (`profiles.yml`), which says *how to connect* (warehouse type, file or
project, dataset) and is kept out of git, because on a real project it holds connection details. Inside the profile,
each named connection is a *target* (`duckdb`, `bigquery`); `target: duckdb` at the top = the default one. Copy the
example, then open it and read it:

```bash
cd velib_dbt
cp profiles.yml.example profiles.yml
```
On Windows, `cp` also works in PowerShell; in cmd, the second line is:
```bat
copy profiles.yml.example profiles.yml
```

Two *targets* are defined: `duckdb` (the default, `target: duckdb`) and `bigquery`. Use `duckdb` unless your
teacher says "BigQuery" (then see 0.6).

You should see a file `velib_dbt/profiles.yml` whose `duckdb` target has `path: velib.duckdb`.

### 0.5 Connection test and packages

Let us prove that dbt can open the warehouse: `dbt debug` checks the project, the profile and the connection,
without building anything. Then install the *package* this lab uses: a dbt project written by others that you reuse,
listed in `packages.yml` and installed by `dbt deps`; here **dbt_utils**, with generic tests such as
`unique_combination_of_columns` and `accepted_range`.

```bash
dbt debug          # last line: "All checks passed!"
dbt deps           # installs dbt_utils (a package of ready-made tests and macros) into dbt_packages/
```

> `dbt deps` downloads from hub.getdbt.com and github.com. If it hangs or fails (proxy, blocked site), use the copy
> shipped with the kit instead, from `velib_dbt/` (any OS; on Windows you can also "Extract all" into `velib_dbt/`):
> ```bash
> python -m zipfile -e ../dbt_packages-offline.zip .
> ```
> It creates `dbt_packages/dbt_utils/`; then skip `dbt deps`.

> dbt first prints a banner saying *"dbt v2 is available … This is dbt Core v1"*: normal, we use dbt Core 1.12 on
> purpose (stable, pip-installable). Ignore it.

You should see `dbt debug` end with **`All checks passed!`**, and a folder `dbt_packages/dbt_utils/` exist.

### 0.6 Only if your teacher says "BigQuery"

Here we run the same project on BigQuery, in your own *dataset* (in BigQuery, a folder of tables in a Google Cloud
project), logged in with **your own Google account** (the address you sent before the course); never a key file.
The login is an *application-default login*: `gcloud` stores a short-lived login of *your* account on your laptop,
and dbt uses it. Your teacher gives you your dataset name: `dbt_<your name>`, or your pair's `grp_<group>_work` when
you work in pairs.

```bash
python -m pip install dbt-bigquery==1.12.4        # in the same venv (already there with the Rodez requirements file)
gcloud auth application-default login             # a browser opens: sign in with YOUR Google account
export DBT_STUDENT_DATASET=dbt_<your name>
dbt debug --target bigquery                       # "All checks passed!"
```
On Windows (PowerShell), the third line is:
```powershell
$env:DBT_STUDENT_DATASET="dbt_<your name>"
```

Then add `--target bigquery` to **every** `dbt` command of this text (`dbt build --target bigquery`,
`dbt show --target bigquery …`), or set `target: bigquery` at the top of your `profiles.yml`. Checkpoints (same
expected numbers as on DuckDB; it only reads your dataset):
```bash
python ../check.py --target bigquery
```
The landing data are tables in `grooptown-dbt-tp.velib_landing` (read-only), not Parquet files. Blocked for more than
10 minutes? Go back to DuckDB (`--target duckdb`, nothing to log in) and tell your teacher.
**Part 4 runs on DuckDB only** (the live feed writes local files): switch back with `--target duckdb` for Part 4.

You should see `dbt debug --target bigquery` end with `All checks passed!`.

✅ **Checkpoint 0:** `check_env.py` says READY, `dbt debug` says *All checks passed!* (with `--target bigquery` if
you use BigQuery). Then, from `velib_dbt/`:

```bash
python ../check.py 0          # Part 0: 5 / 5 checks right, then: Part 0: 100% right · ✓ done, go to Part 1
```

---

## Part 1 — Worked example: a project that already works (55 min)

Read before you type. The goal of Part 1 is to understand **what each file is for** and **what each command does**:
nothing to write yet, every file already works.

### 1.1 Tour of the project (10 min)

First we learn where each kind of file lives. A dbt project is made of *models*: a model is one `.sql` file holding
one `select`, and dbt turns it into a view or a table named like the file. That choice is the model's
*materialization*, *how* it is built in the warehouse: `view` (a saved query, recomputed at each read) or `table`
(the rows are stored).

Next to the models sit a few other kinds of file. A *seed* is a small CSV of the project that dbt loads as a table
(`dbt seed`); ours, `seeds/day_periods.csv`, gives the *day period* of each hour, a named range of hours of the day
(column `period`), e.g. `night` = 0–5 h, `morning_peak` = 7–9 h, `evening_peak` = 17–19 h: one period per hour (24
rows: `hour`, `period`), so a chart can say "morning peak" instead of "8". dbt reads every file through *Jinja*, the
template language it applies before sending SQL to the warehouse: `{{ … }}` inserts a value (a table name, a macro
result), `{% … %}` is logic (`if`, `macro`). A *macro* is a reusable SQL snippet written in Jinja (`{% macro %}`),
called like a function inside models. Finally, a *singular test* is a `.sql` file in `tests/` that returns the *bad*
rows; it passes when it returns none.

Read the tree, then open `dbt_project.yml`.

```text
velib_dbt/
├── dbt_project.yml          the project: name, folders, default materializations (view / table) per folder
├── profiles.yml             where to connect (you made it in 0.4)
├── packages.yml             dependencies (dbt_utils)
├── data/landing/*.parquet   the raw tables loaded by the EL tool (DuckDB reads them in place)
├── seeds/day_periods.csv    a small CSV that dbt loads as a table: the day period (business name) of each hour 0-23
├── macros/                  reusable SQL snippets (Jinja): epoch_to_paris_time
├── models/staging/          sources + 1 model per source table: rename, cast, deduplicate. Nothing else.
├── models/intermediate/     business rules (the reject reasons)
├── models/marts/            what the business uses: dimension, fact, quarantine, aggregates
├── tests/                   singular tests: SQL that returns the BAD rows
└── analyses/                SQL compiled by dbt but never built (ad-hoc questions)
```

In `dbt_project.yml`, find where it says that staging models are **views** and marts are **tables**.

You should see, under `models: velib_dbt:`, a block per folder with `+materialized: view` (staging) and
`+materialized: table` (marts).

**Question Q1.1** (in `my_answers.py`): why is it reasonable for staging to be views and marts to be tables?
→ *Answer with one letter in quotes (multiple choice a–d in `my_answers.py`), e.g. `"d"`.*

### 1.2 Sources: what dbt reads but does not build (10 min)

The raw Vélib' polls were loaded by the EL tool, not by dbt: for dbt they are a *source*, a table that someone else
loaded. In SQL you write `{{ source('velib_landing', 'station_status') }}`, never the physical name: dbt resolves it
per target (a Parquet file on DuckDB, a table on BigQuery). dbt can test a source before anything is built, with
*generic (data) tests*: tests declared in YAML on a model or a column (`not_null`, `unique`, `relationships`…), which
dbt turns into a query that counts the bad rows.

Open `models/staging/_velib_landing__sources.yml`. The source has **tests**: `not_null` on some columns, and a
`unique_combination_of_columns` on `(station_id, feed_last_updated)` with `severity: warn`; *severity `warn`* means
the test reports its bad rows as `WARN N` instead of failing the build.

**Question Q1.2 (predict before you run!):** yesterday you found that some polls were delivered twice (`*_retry.json`
files). How many rows do you expect the uniqueness test to flag? Write your guess on paper; after step 1.3, write the
number the test really reported in `my_answers.py`.
→ *A whole number without quotes: the N of the `WARN N` line, e.g. `1234`.*

Now open `models/staging/stg_station_status.sql` and `macros/epoch_to_paris_time.sql`. It is a *staging model*: one
model per source table that only renames, casts and removes duplicates. Note:

- every column is renamed to a clear name (`num_bikes_available` → `bikes`);
- epoch seconds become Paris local time through a **macro** (written once, used twice);
- duplicates are removed with `row_number() over (partition by station_id, polled_at_epoch …)` = 1.

You should see, in the staging model, `{{ source(...) }}` in the `from` and `{{ epoch_to_paris_time(...) }}` in
the `select`: no file path, no time-zone code written twice.

### 1.3 Build the staging layer (10 min)

Time to build the staging views, run their tests and check your prediction of Q1.2. dbt draws a *DAG* (*directed
acyclic graph*): the graph of "who reads whom" between sources, seeds, models and tests, drawn from `source()` and
`ref()`; you see it in step 1.5. `dbt build` runs seeds + models + snapshots + tests in the order of the DAG (a model
is built only after what it reads), and a failed test stops what depends on it. `--select staging` limits it to the
models of the `models/staging/` folder (and the tests attached to them and to their sources). Load the seed, then
build staging:

```bash
dbt seed                     # loads seeds/day_periods.csv as a table
dbt build --select staging   # builds the staging models AND runs their tests (and the source tests)
```

Read the output: one line per model (`OK created sql view model …`) and per test (`PASS`, `WARN`, `FAIL`).

**Create first, then load:** `dbt seed` is the step that **creates** `day_periods`, with the column type declared in
`seeds/_seeds.yml` (`column_types: hour: integer`), not guessed from the CSV. Never create that table yourself; a model
that `ref()`s it before the seed has run fails with `day_periods does not exist`: run `dbt seed`, then the model.

You should see `PASS=1` for `dbt seed`, and `Done. PASS=13 WARN=1 ERROR=0` for `dbt build --select staging`; the only
yellow line is the uniqueness test on the source, **`WARN 2400`** (were you right?): 2,400 duplicated rows in the
landing layer, which staging removes.

Now build **everything that is enabled** (staging + the dimension `dim_stations`, which Part 2 needs):

```bash
dbt build                    # last line: PASS=22 WARN=1 ERROR=0
python ../check.py 1
```

✅ **Checkpoint 1.3:** ✓ on `seed day_periods loaded (24 rows)`, `source uniqueness test: WARN 2400`,
`stg_station_status: 111600 rows, first poll in Paris time` (= `2026-11-16 00:00:24`), `stg_station_information:
198 rows` and `dbt build: dim_stations built`; the later steps of Part 1 are still ✗ (not done yet).

👀 **Your tables exist now: look at them.** [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md) shows how to open `velib.duckdb` in
the DuckDB UI (`python ../view_db.py`, a web page on your laptop). You use it in step 1.6.

### 1.4 Look at data and at compiled SQL (10 min)

Now we look at the rows of a model without building it, and at the plain SQL dbt sends to the warehouse. `dbt show`
runs a model's query and prints a few rows; it builds nothing. `dbt compile` writes the *compiled SQL*: your model
after Jinja is replaced (`{{ source() }}`, `{{ ref() }}`, macros), the exact SQL the warehouse runs, written to
`target/compiled/`.

```bash
dbt show --select stg_station_status --limit 5     # runs the model's query, shows 5 rows (builds nothing)
dbt compile --select stg_station_status            # turns Jinja into plain SQL
```

Open `target/compiled/velib_dbt/models/staging/stg_station_status.sql`.

You should see 5 rows with clear column names (`station_id`, `station_code`, `polled_at`, `polled_at_epoch`,
`bikes`, …) and `polled_at` in Paris time (e.g. `2026-11-16 00:00:24`, the first poll). In the compiled file, `{{ source(...) }}` became a Parquet path and `{{ epoch_to_paris_time(...) }}`
became `to_timestamp(...) at time zone 'Europe/Paris'`. **dbt is a SQL compiler + an orchestrator**: the warehouse
does all the work.

**Question Q1.4:** which `dbt` command would you use to *only* run the tests of staging, without rebuilding the models?
Write it in `my_answers.py`, then try it (it should print `PASS=12 WARN=1`).
→ *The full command in quotes, as you type it in `velib_dbt/`, e.g. `"dbt run --select marts"`.*

### 1.5 Documentation and lineage (10 min)

dbt can write a web site of your project from the YAML descriptions, with the *lineage graph* (the DAG of step 1.3):
the graph of models, sources, seeds and tests, linked by `ref()` and `source()`, in whose order dbt builds.

```bash
dbt docs generate
dbt docs serve --port 8081          # opens http://localhost:8081; stop it with Ctrl+C
```

Click `stg_station_status`, then the **lineage graph** button (bottom right). **Stop `dbt docs serve` (Ctrl+C)
before continuing**: while it runs you can still build, but other tools may find the database file locked.

You should see every description you saw in the YAML files on the page of the model, and a graph from the
source `station_status` to `stg_station_status`.

✅ **Checkpoint 1.5:** the checker shows ✓ on `documentation generated`:
```bash
python ../check.py 1
```

### 1.6 Look at your warehouse with your own eyes (8 min)

dbt told you *"OK created"*; now **see** what it created, and read two numbers from the data. Start the DuckDB UI
(details and screenshots: [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md)):

```bash
python ../view_db.py          # opens http://localhost:4213 in your browser; Ctrl+C to stop
                              # no internet? python ../view_db.py --sql "SUMMARIZE stg_station_status"
```

In the left panel open **velib → main**: which names are **views**, which are **tables**? (compare with your answer
to Q1.1). Click `dim_stations`, then the column `capacity` in the column explorer. Then add a cell (`+`) and run
`SUMMARIZE stg_station_status`: `SUMMARIZE <table>` is a DuckDB command that gives one line per column with its
type, `min`, `max`, number of distinct values and of NULLs.

You should see the staging names as views, `dim_stations` and `day_periods` as tables; `SUMMARIZE` prints one
line per column of `stg_station_status`.

**Question Q1.6a:** in `stg_station_status`, what is the **smallest** value of `bikes`? **Question Q1.6b:** in
`dim_stations`, what is the **largest** station capacity? Write both numbers in `my_answers.py`, then run
`check.py 1` (command below).
→ *Two whole numbers without quotes, read in the data (Q1.6a may be negative: keep the minus sign, e.g. `-7`;
Q1.6b is a number of docks, e.g. `45`).* (Q1.6a is a preview of Part 2: staging does not filter anything.)

<details><summary>Hint</summary>

`SUMMARIZE <table>` gives one line per column with its `min` and `max`. In the column explorer, clicking a numeric
column shows its histogram from min to max.
</details>

> ⚠ `view_db.py` opens a **copy** of `velib.duckdb`, so dbt keeps working. If you open the real file with another
> tool (DuckDB CLI, DBeaver): the staging views read `data/landing/*.parquet`, a path **relative to `velib_dbt/`**
> (open the tool from that folder, or you get *"No files found that match the pattern"*), and **close it before
> running dbt again** (one writer at a time). A DuckDB CLI must be the **same version** as the Python package
> (1.5.5): see [`DUCKDB-VIEW.md`](DUCKDB-VIEW.md).

✅ **Checkpoint 1:**
```bash
python ../check.py 1
```
→ `Part 1: 12 / 12 checks right`, then `Part 1: 100% right · ✓ done, go to Part 2` (the percentage counts right checks only: one ✗ and it says `✗ not done yet`).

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

We give every staged poll a `reject_reason` (NULL when valid), without losing a single row: the quarantine of
Step 2.2 needs the bad rows too. This is an *intermediate model*, a model between staging and marts that applies
business rules and is never read by end users. It reads the staging models with `ref('model')`, the way a model reads
another model: dbt writes the real table name *and* draws the arrow in the DAG, so it builds the referenced model
first. To keep the polls of stations missing from the reference data, it needs a *left join*, which keeps every row of
the left table, with NULLs when the right table has no match (an inner join drops it).

Fill the 4 blanks of `models/intermediate/int_station_status_checked.sql` (the reference model, the two rules, the
join type), then delete its first line and run:

```bash
dbt build --select int_station_status_checked
python ../check.py 2
```

You should see `Done. PASS=2` (the model + the `accepted_values` test on `reject_reason`).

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

Now we split the flagged rows in two tables. The valid polls that dashboards read go to a *fact table* (`fct_`), one
row per event measured (here: one valid poll of one station). The rejected ones, which someone must look at, go to a
*quarantine table*: the rejected rows, kept with their reason instead of being silently filtered out. Fill the one
blank of `models/marts/fct_station_status.sql` and of `models/marts/rejected_station_status.sql` (a `where`
condition on `reject_reason`), delete their first lines, then:

```bash
dbt build --select fct_station_status rejected_station_status
python ../check.py 2
```

You should see `Done. PASS=2` (two tables created).

✅ **Checkpoint 2.2:** `fct_station_status` 110,452 rows, `rejected_station_status` 1,148 rows, and per day
`2026-11-16: 287 polls / 56808 rows`, `2026-11-17: 271 polls / 53644 rows`.

<details><summary>Hint</summary>

In SQL, `x = null` is never true: the operator for "is missing" is `is null` (and `is not null`).
</details>

### Step 2.3 — Tests: prove it (15 min)

Now the warehouse must *prove* the numbers of Step 2.2: no row lost between staging and the two marts, and no bad
value left in the fact. We use three kinds of test, in three parts.

**(a) Reconciliation test.** A *reconciliation* checks that counts add up across layers (`staged = valid + rejected`).
Write it as a singular test (seen in 1.1: a `.sql` file in `tests/` that returns the *bad* rows, and passes when it
returns **no rows**): fill the 2 blanks of `tests/assert_no_row_lost.sql` so that it returns a row when
`staged ≠ valid + rejected`.

**(b) Enable** the two other singular tests in `tests/` (delete their first line; nothing to fill). Read them: what
does each one check?

**(c) Generic tests in YAML.** At the end of `models/marts/_marts__models.yml`, under the comment `STEP 2.3 (c)`, a
**skeleton** of `fct_station_status` is commented out: uncomment it (select the lines, then Ctrl+/ or Cmd+/ in VS
Code; `  - name: fct_station_status` must be aligned with `  - name: dim_stations` above) and fill its 4 blanks. Two
of its tests are new: a `relationships` test says that every value of a column must exist in a column of another
model (a foreign key that dbt checks), and `dbt_utils.accepted_range`, a dbt_utils test, says that every value is
between `min_value` and `max_value`. The skeleton gives these tests:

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

Then run the tests with `dbt test`, which runs tests only, without rebuilding models. dbt writes everything it parsed
(models, tests, their SQL) to `target/manifest.json`, and `check.py` reads your YAML tests there, so run a dbt
command after each YAML change:

```bash
dbt test --select fct_station_status rejected_station_status    # tests attached to these models
dbt test --select test_type:singular                            # the 3 singular tests
python ../check.py 2
```

You should see `Done. PASS=9` for the first command (the 6 YAML tests of the fact + the 3 singular tests, which read
the fact) and `Done. PASS=3` for the second; no `FAIL`.

✅ **Checkpoint 2.3:** everything `PASS`, and `check.py` shows ✓ on `2.3a` (it also runs your reconciliation test on a
sabotaged copy of the fact: it must catch it), `2.3b` and the two `2.3c` lines (it reads your YAML tests in
`target/manifest.json` and runs their compiled SQL).

<details><summary>Hint for the YAML (c)</summary>

`check.py` lists the tests it does not find. Indentation: `data_tests:` is at the same level as `columns:`
(model tests) or under `- name: station_id` (column tests); `arguments:` is indented under the test name. After a
change, run the tests again (dbt rewrites `target/manifest.json`):

```bash
dbt test --select fct_station_status
```
</details>

Then **break it on purpose**: in `fct_station_status.sql`, temporarily replace your `where` with `where true`, run
the build below (the `+` = the model and everything downstream) and look at which tests fail and why. Put your
`where` back and run the same build again.

```bash
dbt build --select fct_station_status+
```

After the sabotage you should see several red `FAIL N` lines, among them the reconciliation test (`FAIL 1`), the
`accepted_range` test on `bikes` and the `relationships` test on `station_id`; the models downstream are `SKIP`.

**Question Q2.3a:** after your sabotage, how many rows does the `relationships` test on `station_id` report (the *N*
of `FAIL N`)? Which reject reason does that number remind you of?
→ *A whole number without quotes, the N of the `FAIL N` line, e.g. `1234` (the reason is for you, not written).*
**Question Q2.3b:** would it have been better to discover this in a dashboard? What is the cost of a test vs the cost
of a wrong number in a meeting?
→ *One letter in quotes (multiple choice a–d in `my_answers.py`), e.g. `"d"`.*

### Step 2.4 — Hourly occupancy per station (5 min)

This step only reads a finished aggregate model: Day 1, Part 2, step 2.2, written in SQL. It is a *mart*
(*aggregate*), a table shaped for one business question, here one row per station × day × hour. It counts only
*renting stations*, whose feed says `is_renting = true` (open to rent bikes); a closed or test station is left out of
the occupancy numbers. There is nothing to fill in `models/marts/mart_station_hourly.sql`: read it, delete the first
line, build.

```bash
dbt build --select mart_station_hourly
python ../check.py 2
```

You should see `Done. PASS=1`.

✅ **Checkpoint 2.4:** `mart_station_hourly` 9,384 rows (station × day × hour) and 109,083 polls of renting known
stations.

### Step 2.5 — The rhythm of the network (15 min)

The rebalancing team reads one chart every morning: for each hour of the day, the share of renting stations that are
empty / full, with the business name of the hour. That name is the day period of 1.1, the named range an hour belongs
to (`night`, `morning_peak`, `evening_peak`…), one row per hour in the seed `day_periods`; a seed is read exactly like
a model, with `ref()`: `{{ ref('day_periods') }}`. The share is computed as an average: with `is_empty` = 1 or 0 per
poll, `avg(is_empty)` is the share of empty polls.

Fill the 4 blanks of `models/marts/mart_network_rhythm.sql` (when a station is full, the average for `empty_share`,
the `group by`, the seed), delete the first line, then:

```bash
dbt build --select mart_network_rhythm
python ../check.py 2
dbt show --select mart_network_rhythm --limit 24
```

You should see `Done. PASS=1`, then 24 rows, one per hour, each with a period (`morning_peak` at 7, 8 and 9,
`evening_peak` at 17, 18 and 19).

✅ **Checkpoint 2.5:** 24 rows, every hour has a period, and the empty/full shares are **the Day 1 ones**
(`check.py` compares all 48 numbers). For example hour 9 (`morning_peak`): `empty_share 0.1019`,
`full_share 0.0588`.

<details><summary>Hint</summary>

Empty = no bike (`fct.bikes = 0`), full = no free dock (`fct.docks = 0`). `empty_share = round(avg(is_empty), 4)`
with `is_empty` a 0/1 number, grouped by `poll_hour`; the period comes from the seed: `ref('day_periods')`.
</details>

Then enable the analysis `analyses/top_empty_stations.sql` (delete its first line) and run it:

```bash
dbt show --select top_empty_stations --limit 10
```

You should see **Victor Cousin - C…** as the top station, with an empty share of about **0.229** (Day 1, step
2.3). `check.py` runs the compiled analysis (`target/compiled/…/top_empty_stations.sql`) and checks it.

**Question Q2.5a:** at which hour is the network most often empty? → *A whole number from 0 to 23 without quotes
(the `poll_hour` value, e.g. `14` for 14:00–14:59).* **Question Q2.5b:** explain it with commuters' trips.
→ *One letter in quotes (multiple choice a–d in `my_answers.py`), e.g. `"d"`.*

### End of Part 2: the whole project

To finish Part 2, rebuild everything from scratch in one command and look at the full lineage:

```bash
dbt build                     # seeds + models + tests, in dependency order
python ../check.py            # Parts 0-2: every line ✓
dbt docs generate             # then look at the full lineage graph (dbt docs serve --port 8081)
```

You should see `Done. PASS=37 WARN=1 ERROR=0` (the only warning is still the 2,400 duplicates of the source).

✅ **Checkpoint 2:** `Part 2: 14 / 14 checks right`, then `Part 2: 100% right · ✓ done, go to Part 3`. Look at
`rejected_station_status` and `mart_network_rhythm` in the DuckDB UI too (stop it with Ctrl+C and start it again to
see the new tables):

```bash
python ../view_db.py
```

---

## Part 3 — Open task (25 min): choose ONE

Now you write a model, a test or a unit test yourself. Each option starts from a **skeleton** already in your
project (disabled or commented out, with blanks `____`): it gives what you learn by reading and leaves you what you
learn by writing. Give your work a YAML description and at least one test. `check.py 3` checks the three options and
keeps your best one (**one option done = Part 3 at 100%**).

### A. Empty-station events

The rebalancing team wants an alert each time a **renting** station *becomes empty* (previous poll > 0 bikes, this
poll = 0) or *stops being empty* (≈ Day 1 step 3.3, and the Kafka lab's exercise 3 as a batch job). That is an *event
table*: one row per change of state, not one row per poll. To compare a poll with the previous one, use the *window
function* `lag(x) over (partition by … order by …)`: the value of `x` on the previous row of the same group, in the
given order; NULL on the first row of a group.

The skeleton is `models/marts/mart_station_empty_events.sql` (5 blanks; columns `station_id`, `polled_at`,
`polled_at_epoch`, `event` = `became_empty` / `no_longer_empty`). Fill it, delete its first line, then add the model
to `models/marts/_marts__models.yml` with a description and an `accepted_values` test on `event` (copy the style of
the `accepted_values` test on `reject_reason` in `models/intermediate/_intermediate__models.yml`, with
`values: ['became_empty', 'no_longer_empty']`).

```bash
dbt build --select mart_station_empty_events
python ../check.py 3
```

You should see `Done. PASS=2` (the model and its `accepted_values` test), then in `check.py 3` the events
**`{'became_empty': 784, 'no_longer_empty': 770}`** (the Kafka lab and Day 1 find the same 784 / 770).

<details><summary>Hint (A)</summary>

Start from `fct_station_status` (only `is_renting` rows), add `lag(bikes) over (…) as prev_bikes` in a CTE (a
named sub-query `with x as (select …)` at the top of the model), then keep
the rows where `prev_bikes > 0 and bikes = 0` (became_empty) or `prev_bikes = 0 and bikes > 0` (no_longer_empty).
The first poll of a station has no previous one: `prev_bikes` is null, the row is dropped.
</details>

### B. A data-quality warning: holes in the feed

The feed is polled every 5 minutes. We list each poll that comes **more than 7.5 minutes** after the previous one,
with the *gap* in minutes (the time between two consecutive polls of the network,
`polled_at_epoch - lag(polled_at_epoch)`, in seconds). Some holes are real: they must be documented, not block the
build, so this test only **warns**. A singular test gets severity `warn` with `{{ config(severity = 'warn') }}` at the
top of the file; it then reports `WARN N` instead of `FAIL N`.

The skeleton is `tests/warn_feed_gaps.sql` (4 blanks: the model of the valid polls, the order of the feed, seconds →
minutes, 7.5 minutes in seconds). Fill it, delete its first line, then:

```bash
dbt test --select warn_feed_gaps
python ../check.py 3
```

You should see **`WARN 3`**: three rows with gaps of **10.0, 85.0 and 9.9** minutes (the gap in minutes is a
column of your result).
**Question Q3B:** where do the 3 holes come from? → *One letter in quotes (multiple choice a–d in
`my_answers.py`), e.g. `"d"`; leave it `None` if you chose option A or C.*

<details><summary>Hint (B)</summary>

One row per poll first (`select distinct polled_at_epoch from fct_station_status`), then
`lag(polled_at_epoch) over (order by polled_at_epoch)`: no `partition by`, the feed is one sequence. Keep the rows
where the difference is above `7.5 * 60` seconds.
</details>

### C. A unit test

Here we prove the *logic* of the reject rules of Step 2.1 on four hand-written rows, including a trap: an unknown
station with a negative counter (which reason wins?). That is a dbt *unit test*: it runs one model on a few
hand-written input rows (`given`) and compares its output with expected rows (`expect`); no real data needed. Data
tests check the *data*; unit tests check the *logic*.

At the end of `models/intermediate/_intermediate__models.yml` a `unit_tests:` block for
`int_station_status_checked` is commented out: uncomment it (Ctrl+/ or Cmd+/ in VS Code) and fill its 5 blanks
(the reference model, then the expected `reject_reason` of each row; a missing reason is written `null` in YAML, and
it becomes SQL NULL in the expected rows). Syntax:
<https://docs.getdbt.com/docs/build/unit-tests>.

```bash
dbt test --select test_type:unit
python ../check.py 3
```

You should see `Done. PASS=1`. A wrong guess for the trap gives `FAIL 1` with a diff of the expected and actual
rows: read it, it is the answer. `check.py` also reads your unit test in `target/manifest.json` (at least 4 input
rows, one expected row per reason plus a valid one, and the unknown-station-with-a-negative-counter trap).

<details><summary>Hint (C)</summary>

`given:` has two inputs, `ref('stg_station_status')` (rows with `station_id`, `bikes`, `docks`) and
`ref('stg_station_information')` (one row: `station_id: 1, capacity: 10`); `expect:` lists `station_id`, `bikes`,
`reject_reason` (write `null` for the valid row). The rules are a `case when`: the first true line wins.
</details>

**★ Going further** (if you finish early):
- declare an **exposure** and find it in the lineage graph. *An exposure is a downstream consumer of your models
  that dbt does not build (a dashboard, a notebook, an app), declared in YAML with its owner and the models it reads
  (`depends_on: [ref('…')]`). It appears at the end of the lineage graph and lets you rebuild and test exactly what it
  reads: `dbt build --select +exposure:<name>`.* Declare the morning dashboard of the operations team that reads
  `mart_network_rhythm` (a block `exposures:` with `name`, `type: dashboard`, `owner: {name: …}` and `depends_on`, in
  any `.yml` of `models/`; syntax: <https://docs.getdbt.com/docs/build/exposures>); `check.py 3` shows a ★ line for it;
- incremental models, snapshots, freshness and contracts: that is **Part 4** below;
- read `profiles.yml`: what would change to run the *same* project on BigQuery? (answer: only `--target bigquery`
  and a dataset; the SQL is written to work on both, and the macro `epoch_to_paris_time` has a BigQuery version).

✅ **Checkpoint 3:** with one option done,
```bash
python ../check.py 3
```
→ `Part 3: 100% right · ✓ done, go to Part 4`.

---

## Part 4 — Production patterns: the feed keeps arriving (45 min)

Until now the landing was loaded **once**. In production the EL tool runs every few hours and **appends** what it
received, sometimes late, sometimes twice. Rebuilding everything at each delivery gets expensive. Part 4 shows the
four dbt features that deal with this, each defined in its step: **incremental models** (4.1:
add only the new rows), **snapshots** (4.2: keep the old versions of an overwritten table), **source freshness** (4.3:
alert when the loader stops) and **contracts** (4.4: a promised column list and types).
Every model of Part 4 is already written: you read, predict, run and break.

The script `live_feed.py` (in `student/`) plays the loader. It delivers the same polls as `data/landing/` in
**3 batches**, into `data/live/`, with two loader columns: `_batch_id` and `_loaded_at` (the UTC time of delivery):

| Batch | Polls delivered (Paris time) | The trap |
|---|---|---|
| 1 | Mon 16 Nov, except the "retry" file of 23:40 | — |
| 2 | Tue 17 Nov 00:00–11:59, except 08:00–08:59 + the 16 Nov 23:40 retry file | a **late duplicate** |
| 3 | Tue 17 Nov 12:00–23:59 + the missed 08:00–08:59 polls | **late-arriving** data, older than what is loaded |

The station reference file is overwritten at each batch: in batch 2 station 6296 grows from 34 to 38 docks and
station 38060 is renamed; in batch 3 station 6296 goes to 36 docks and station 38407 disappears.

Two words of the table: a **late duplicate** is a poll delivered a second time in a later batch (the loader retried);
**late-arriving data** are polls delivered *after* newer polls were already loaded (the loader missed a file and
sends it later).

**Start Part 4 again at any time, in one command** (from `velib_dbt/`):

```bash
python ../live_feed.py reset --all
```

It asks
`[y/N]`, deletes the delivered batches (`data/live/`) **and** your warehouse `velib.duckdb`, runs `dbt build` to
rebuild Parts 1–3 from your files (your `.sql` / `.yml` are not touched), and prints the next command. You are then
back at the start of 4.0, batch 1 not delivered yet. A checkpoint of 4.1 or 4.2 that was ✓ once **stays ✓**
("done earlier") after a reset or the 4.3 experiment: `check.py` remembers it in `velib_dbt/.check_progress.json`.

### 4.0 Switch Part 4 on (3 min)

We turn on the Part 4 models and receive the first delivery of the loader. The switch is a *project variable*
(`vars:`), a value in `dbt_project.yml` that models read with `var()`; here `part4_live` switches the Part 4 models
on. Each *batch* (or *delivery*) is one run of the loader that appends files to `data/live/`. In `dbt_project.yml`,
set `part4_live: true` (last lines). Then deliver batch 1 and build:

```bash
python ../live_feed.py next                  # "Delivered batch 1: 58200 station_status rows"
dbt build --select live+ snap_stations       # the live models, their tests, and the snapshot
python ../check.py 4                         # Part 4 checkpoints, they know which batch you are at
```

Open `models/live/`: `stg_live_station_status` (a view on the batches), and two **incremental** models.
This command shows what was delivered (`reset --all` starts Part 4 again, box above):

```bash
python ../live_feed.py status
```

You should see `Delivered batch 1: 58200 station_status rows`, `Done. PASS=10 WARN=0 ERROR=0`, and in
`check.py 4` a ✓ on `4.0` and hints saying `right so far (batch 1 of 3)`.

### 4.1 Incremental models: naive vs robust (15 min)

Which way of picking "the new rows" survives a late duplicate and late-arriving data? Both Part 4 models are
*incremental models*: tables that dbt **does not rebuild**; at each run it selects only the new rows
(`{% if is_incremental() %} … {% endif %}`) and adds them to the existing table (`{{ this }}`). They differ in two
ways. The first is the clock they trust: *event time*, when the poll happened (`polled_at_epoch`), or *load time*,
when the loader delivered it (`_loaded_at`). The second is the strategy: `append` inserts the new rows, while `merge`
updates the rows whose `unique_key` already exists and inserts the others; the `unique_key` is the column(s) that
identify one row of an incremental model, here `[station_id, polled_at_epoch]` (one poll of one station). Compare the
two models:

| | `live_polls_naive.sql` | `live_polls.sql` |
|---|---|---|
| new rows = | `polled_at_epoch > max(polled_at_epoch)` (**event** time) | `loaded_at > max(loaded_at)` (**load** time) |
| strategy | `append` (insert) | `merge` on `unique_key = [station_id, polled_at_epoch]` |

**Predict before you run:** after batch 2 and after batch 3, will each model have the right number of rows
(= the distinct polls delivered)? Write your prediction, then run **each line on its own, in this order**: deliver
**one** batch, build, check. Both incremental models must be built after **each** batch: built only once after the
3 batches, the naive model reads everything in its first run and never shows its bug.

```bash
python ../live_feed.py next
dbt build --select live+ snap_stations
python ../check.py 4   # batch 2
python ../live_feed.py next
dbt build --select live+ snap_stations
python ../check.py 4   # batch 3
```

You should see `check.py 4` say, before batch 3, "right so far (batch N of 3)"; after batch 3, a yellow
`WARN 1` on `warn_live_polls_naive_incomplete`.

✅ **Checkpoint 4.1:** after batch 3, `live_polls` = **111,600** rows, `live_polls_naive` = **109,200**, and the test
`warn_live_polls_naive_incomplete` says `WARN 1`.

<details><summary>Hint: <code>live_polls_naive</code> = 111,600, or other wrong counts</summary>

`naive 111600` after batch 3 means the naive model was built **once**, after the 3 batches were delivered (its first
run is a full build that reads every row), or rebuilt with `--full-refresh`. Start Part 4 again and build after
**each** batch:

```bash
python ../live_feed.py reset --all                                    # answer y
python ../live_feed.py next
dbt build --select live+ snap_stations   # batch 1
python ../live_feed.py next
dbt build --select live+ snap_stations   # batch 2
python ../live_feed.py next
dbt build --select live+ snap_stations   # batch 3
python ../check.py 4
```
</details>

**Questions Q4.1a–c** (in `my_answers.py`): (a) which 2,400 polls did the naive model miss, and why?
→ *one letter in quotes, e.g. `"d"`.* (b) In `live_polls.sql`, remove `unique_key` (and set
`incremental_strategy = 'append'`), then restart Part 4 and replay batches 1 and 2 (the last two commands twice):

```bash
python ../live_feed.py reset --all
python ../live_feed.py next
dbt build --select live+ snap_stations
```

The uniqueness test on `live_polls` fails; how many rows does it
report (the *N* of `FAIL N`), and why? → *a whole number without quotes, e.g. `1234`.* **Put the file back
afterwards**, then run `reset --all` again and replay the 3 batches: `check.py` checks the file.
(c) A full rebuild (`dbt build --full-refresh`) would be correct too: why don't we always do that? → *one letter in
quotes, e.g. `"a"`.*

### 4.2 Snapshot: keep the history of a table that is overwritten (10 min)

The loader overwrites the station reference file at each batch, yet we want to keep yesterday's capacity of each
station. That is the job of a *snapshot* (*SCD type 2*, for *slowly changing dimension type 2*): a table where dbt
keeps every version of a row; at each run it compares the current rows with the last known version and closes / opens
versions. Two columns say when: `dbt_valid_from` / `dbt_valid_to`, when a version became current / stopped being
current; `dbt_valid_to` NULL = the current version.

With **`strategy: check`** there is a new version when one of the listed columns changes, and with
**`hard_deletes: invalidate`** a row that disappears gets its version closed. Read `snapshots/snap_stations.yml`
(`strategy: check` on `name` and `capacity`, `hard_deletes:
invalidate`). The snapshot ran in every `dbt build` above. Look at the result:

```bash
dbt show --limit 10 --inline "select station_id, name, capacity, dbt_valid_from, dbt_valid_to
                   from {{ ref('snap_stations') }} where station_id in (6296, 38060, 38407)
                   order by station_id, dbt_valid_from"
```

(The snapshot keeps the columns of the **source**: `name`, not `station_name`. `dbt_valid_from` is the time the
snapshot *ran*, not a business date: with `strategy: check` dbt cannot know when the change really happened.)

You should see three versions of station 6296 (capacity 34, 38, 36; only the last with an empty
`dbt_valid_to`), two names for 38060, and one closed version for 38407.

✅ **Checkpoint 4.2:** 201 rows, 197 current (`dbt_valid_to is null`), and station 6296 has the capacity history
34 → 38 → 36 (`check.py 4` checks it).

**Question Q4.2:** what happens to the history if nobody runs the snapshot between batch 2 and batch 3? Why is a
snapshot a *source of truth* that you must back up, unlike a model? → *One letter in quotes (multiple choice a–d in
`my_answers.py`), e.g. `"d"`.*

### 4.3 Source freshness: is the loader still alive? (7 min)

We want an alert when the loader stops delivering, before a dashboard shows yesterday's numbers as today's. dbt calls
this *source freshness*: it compares the newest value of a load-time column of a source (`loaded_at_field`) with now,
and says PASS / WARN / ERROR STALE by thresholds. `models/live/_velib_live__sources.yml` declares `loaded_at_field: _loaded_at` and a `freshness` rule (warn
after 6 hours, error after 24 hours). Run:

```bash
dbt source freshness            # PASS: the last batch was loaded a few minutes ago
```

Now simulate a loader that stopped: start Part 4 again, then deliver batch 1 as if it had been loaded 30 hours ago
and run the check again:

```bash
python ../live_feed.py reset --all          # answer y
python ../live_feed.py next --hours-ago 30
dbt source freshness            # ERROR STALE (30 h > 24 h)
```

You should see `PASS` the first time, **`ERROR STALE`** the second time.

**Question Q4.3a:** what did `dbt source freshness` say for the batch loaded "30 hours ago"? → *One letter in quotes
(a–d in `my_answers.py`), e.g. `"a"`.* **Question Q4.3b:** freshness checks the **load** time, not the time of the
polls (which are from November 2026). Why is that the right choice? Where would you run this command in production
(and how often)? → *One letter in quotes, e.g. `"d"`.*
Then go back to a normal state: start Part 4 again and replay the 3 batches (`next` without `--hours-ago`), with a
build after each one:

```bash
python ../live_feed.py reset --all          # answer y: rebuilds Parts 1-3
python ../live_feed.py next                 # batch 1 (same lines on every OS)
dbt build --select live+ snap_stations
python ../live_feed.py next                 # batch 2
dbt build --select live+ snap_stations
python ../live_feed.py next                 # batch 3
dbt build --select live+ snap_stations
python ../check.py            # Parts 0-3 and 4.1, 4.2 right again
```

### 4.4 Contract: a promise to the consumers of `dim_stations` (10 min)

Dashboards and teams read `dim_stations`; we make its shape (column names and types) a promise to them, checked
**before** the table is built. That promise is a *model contract*: column names and `data_type`s declared in YAML with
`contract: enforced: true`; dbt refuses to build if the SQL does not return exactly them. In
`models/marts/_marts__models.yml`, under `- name: dim_stations`, add:

```yaml
    config:
      contract:
        enforced: true
```

and a `data_type` to **every** column of the table: `station_id: bigint` (also add
`constraints: [{type: not_null}]`, a *constraint* being a rule the warehouse enforces on a contracted column),
`capacity: integer`, and the 4 columns not listed yet in the YAML:
`station_code: varchar`, `station_name: varchar`, `lat: double`, `lon: double` (a contract with a missing column fails).
A contract uses the type names of the warehouse: on BigQuery, write `string` instead of `varchar` and `float64` instead of `double`.
Build it; it must pass:

```bash
dbt build --select dim_stations
```

Now **break the promise**: in `dim_stations.sql`, write `cast(capacity as varchar) as capacity`, and run the same
build again.

You should see the first build pass, and the broken one stops with a red error **before** creating the table.

✅ **Checkpoint 4.4:** the build fails **before** creating the table, with a *data type mismatch* on `capacity`
(`VARCHAR` vs `INTEGER`). Put the SQL back, build again and check:

```bash
dbt build --select dim_stations
python ../check.py 4
```

`check.py` reads your contract in `target/manifest.json` and checks that `capacity` is an INTEGER again in the warehouse.

**Question Q4.4a:** what did dbt say when you built the broken `dim_stations`? **Question Q4.4b:** a test would also
have caught a wrong type, so what does a contract give you that a test does not? (Hint: *when* does each one run,
and what is in the table when it fails?) → *For each: one letter in quotes (a–d in `my_answers.py`), e.g. `"d"`.*

✅ **Checkpoint 4:**
```bash
python ../check.py 4
```
→ `Part 4: 14 / 14 checks right`, then `Part 4: 100% right · ✓ done, the lab is finished`.

> **About the engine.** You use **dbt Core 1.12** (Apache 2.0, the 1.x line; 1.13, announced as the last 1.x minor, was still a release candidate in November 2026). The current
> generation, **dbt v2**, ran this lab's starter project unchanged in our tests, but in November 2026 (v2.0.13) its
> DuckDB support still failed on contracts and microbatch models: that is why the lab stays on 1.12.

---

## Exit ticket (5 min, on the shared board)

The teacher shows the link of the board. Write your answers there, alone and without your name.

*Not checked by `check.py`: these are your own words, for the teacher. Run the checker one last time and
note your overall %:*

```bash
python ../check.py
```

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
| `check.py`: `not answered yet` | write your answer in `student/my_answers.py`, in the format given on the `→` line of the question (one letter in quotes, a whole number, or a command in quotes) |
| `check.py`: `no target/manifest.json yet` | run any dbt command in `velib_dbt/` first (`dbt build`) |
| `live_polls` / `snap_stations` not built, or `Required var 'part4_live'` | Part 4: set `part4_live: true` in `dbt_project.yml`, then `python ../live_feed.py next` |
| `No files found that match the pattern "data/live/…"` | Part 4 is on but no batch was delivered: `python ../live_feed.py next` |
| Part 4 numbers are wrong (e.g. `naive 111600, expected 109200`) or an experiment is over | start Part 4 again in one command: `python ../live_feed.py reset --all` (answer y), then 3 times `python ../live_feed.py next && dbt build --select live+ snap_stations` (one batch, one build) |
| `[FAIL] snap_rows` | the snapshot must run after **each** batch; a skipped batch is a lost version: `python ../live_feed.py reset --all`, then replay one batch, one build |
| `check.py`: `write a whole number` | a number question: digits only, no quotes needed (`1234`, `-7`) |
