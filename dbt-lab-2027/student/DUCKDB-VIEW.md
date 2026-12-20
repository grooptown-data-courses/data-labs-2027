# See your data: open `velib.duckdb` with your own eyes

dbt prints `OK created sql table model main.dim_stations`, but **what is in it?** Your warehouse is one file,
`velib_dbt/velib.duckdb`. Three ways to look inside, from the most visual to the most basic. All commands are run
**from `velib_dbt/`**, with the lab venv active.

> **One writer at a time.** DuckDB lets one program write a database file, or several programs read it, never both.
> While a tool holds `velib.duckdb` open, `dbt build` fails with `IO Error: Could not set lock on file`.
> Way 1 avoids this (it opens a copy); with the other ways, **close the tool before you run dbt again**.

## Way 1 (recommended): the DuckDB UI in your browser

```bash
python ../view_db.py          # opens http://localhost:4213 ; Ctrl+C to stop
```

`view_db.py` takes a **snapshot** (a copy) of `velib.duckdb` and opens it in the **DuckDB UI**, a local web page
that comes with DuckDB. Because it is a copy, dbt can keep building while you look, and nothing you type in the UI
changes your real warehouse. After a new `dbt build`, stop it (Ctrl+C) and start it again to see the new tables.

What to click:

1. Left panel, **ATTACHED DATABASES → velib → main**: every table and view dbt built. The icon tells which is a
   **table** (marts, seeds) and which is a **view** (staging, intermediate): compare with `dbt_project.yml` (step 1.1).
   Hover a name: type, estimated rows, number of columns.
2. **Click a table** (e.g. `dim_stations`): the **column explorer** opens at the bottom left, one line per column
   with a small chart (histogram of numbers, number of distinct values for text). **Click a column**
   (e.g. `capacity`): a bigger histogram with its min and max.
3. **`+` (Add Cell)** in the main area: a notebook cell where you type SQL, run with **Ctrl+Enter**
   (macOS: **Cmd+Enter**). The cell's database (top right of the cell) must say **velib**. Try:
   `SUMMARIZE stg_station_status` (one line per column: type, min, max, distinct values, nulls, average…) or
   `FROM dim_stations ORDER BY capacity DESC LIMIT 10`.

![DuckDB UI: the tables and views of velib.duckdb on the left, the column explorer of dim_stations at the bottom left (histogram of lat)](img/duckdb-ui-1-column-explorer.png)

![DuckDB UI: a notebook cell running FROM stg_station_status LIMIT 10, the result grid and its column summary on the right](img/duckdb-ui-2-notebook.png)

*Screenshots taken on the lab database right after step 1.3 (DuckDB 1.5.5, `view_db.py`): 2 tables (`dim_stations`, `day_periods`) and 2 views.*

**Needs internet.** The first start downloads DuckDB extensions (`ui` and the ones it loads: about **100 MB** in our
test, once per laptop, kept in `~/.duckdb/extensions/`), and the page itself is served from `ui.duckdb.org` through
the local server, at every start (made by MotherDuck, the company behind the UI). **Do the download at home, a few days
before the lab**: this command, from `student/`, works even before your first `dbt build` (it opens a one-row demo table,
`demo → main → it_works`):

```bash
python view_db.py --first-start
```

**Your data
never leaves your laptop**: the queries run in the local DuckDB. Ignore the "Sign in to MotherDuck" button.
Offline, `view_db.py` says so and points here: use Way 2 or Way 3.

<details><summary>It does not start</summary>

- Port 4213 already used (another UI still running, another program): `view_db.py` says so and takes the next free port (4214, 4215…); open the address it prints. All 20 ports taken: stop the old `view_db.py` (Ctrl+C in its terminal) or choose a port yourself:

  ```bash
  python ../view_db.py --port 4300
  ```
- `No warehouse yet`: run `dbt build` first (step 1.3). Only preparing your laptop at home? Use `--first-start` (above).
- The page says *Initialization Error*: you opened the real file read-only with another tool; use `view_db.py`.
- No browser opens (remote VM): start it without a browser, then open the `http://localhost:…` address it prints yourself.

  ```bash
  python ../view_db.py --no-browser
  ```
</details>

## Way 2: in the terminal, no internet needed

```bash
python ../view_db.py --tables                                   # the tables and views dbt built
python ../view_db.py --sql "SUMMARIZE stg_station_status"       # min, max, distinct, nulls of every column
python ../view_db.py --sql "FROM dim_stations ORDER BY capacity DESC LIMIT 10"
```

Same snapshot trick: no lock, nothing to install. `SUMMARIZE <table>` is the fastest way to "see" a table you do
not know: for each column its type, min, max, approximate distinct count, average, quartiles and % of nulls.

The **DuckDB CLI** (command-line client) does the same, if you install it. Take the **same version** as the Python
package (1.5.5; the command below prints it) from
<https://github.com/duckdb/duckdb/releases/tag/v1.5.5> (package managers are often older):

```bash
python -c "import duckdb; print(duckdb.__version__)"
```

```bash
duckdb -readonly velib.duckdb          # then, at the D prompt:
.tables                                -- every table and view, with its columns
SUMMARIZE dim_stations;
FROM fct_station_status LIMIT 10;
.quit                                  -- close it BEFORE the next dbt build (it holds the file)
```

This command opens the same web UI from the CLI, on the real file: it locks dbt out until you close it.

```bash
duckdb -ui velib.duckdb
```

## Way 3: a database tool you already use (VS Code, DBeaver)

- **DBeaver**: New connection → DuckDB → path = your `velib_dbt/velib.duckdb`, check **Read-only**. Disconnect
  before the next `dbt build`. The staging **views** read `data/landing/*.parquet`, a path **relative to
  `velib_dbt/`**: in another tool they may fail with *No files found that match the pattern*; the **tables**
  (marts) always work.
- **VS Code**: a DuckDB or SQL-tools extension can open the file the same way (read-only, disconnect before dbt).
  We did not test a specific extension: Way 1 and Way 2 are the supported ones in class.

## What to look at in this lab

| After | Look at | You should see |
|---|---|---|
| step 1.3 | `stg_station_status` (`SUMMARIZE`) | 111,600 rows, `polled_at` as TIMESTAMP (Paris time), the min and max of `bikes` (question Q1.6a): does staging filter anything? |
| step 1.3 | `dim_stations`, column `capacity` | 198 stations, the spread of the capacities (question Q1.6b) |
| step 2.2 | `rejected_station_status` | 1,148 rows, each with its `reject_reason` |
| step 2.5 | `mart_network_rhythm` | 24 rows, one per hour, the empty / full shares of Day 1 |
| Part 4 | `snap_stations` where `station_id = 6296` | 3 versions: 34 → 38 → 36 docks, with `dbt_valid_from` / `dbt_valid_to` |
