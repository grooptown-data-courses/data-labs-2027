# Lab: a lakehouse on your laptop (open table formats, Apache Iceberg)

**Duration:** about 110 minutes, plus an open task at the end.

**What you need:** Docker (Docker Desktop or Docker Engine with Compose v2), about 3 GB of disk, and Docker set to **5 GB of memory** (Docker Desktop: Settings > Resources > Memory; the lab needs about 4). Nothing runs in the cloud.

**You will be able to:** **explain** what an Iceberg table is made of (metadata, manifests, Parquet; Part 1) · **recover** from a bad write with time travel and rollback, and **evolve** a schema and a partitioning without rewriting data (Part 2) · **diagnose** small files and **maintain** a table (compaction, snapshot expiry; Part 3) · **apply** write-audit-publish with a branch and a quality gate (Part 4) · **predict and measure** what the format changes in bytes read (Part 5). Checked by the `[OK]` lines of each script (mapping to activities and checks: `review/05-alignment-map.md`).

**Data:** Vélib' (Paris bike sharing) station feeds, polled every 5 minutes for 2 days (16–17 Nov 2026). This is the same dataset as the PySpark lab.

You will build a small data lake on an S3-compatible object store. On top of it you will manage **tables**, not files, with **Apache Iceberg**: versions, time travel, rollback, schema and partition changes, concurrent writers, compaction, and an audited publish. Finally you will **measure** what an open table format changes in bytes and time.

| Part | Minutes | Type | What you do |
|---|---|---|---|
| 0 | 10 | worked example | Land the raw JSON files on the object store and query them in place |
| 1 | 20 | worked + 3 TODOs | Create an Iceberg table and **look inside it**: metadata JSON, manifest list, manifests, Parquet |
| 2 | 25 | completion (5 TODOs) | Append, an overwrite **accident**, time travel, rollback, schema evolution, partition evolution |
| 3 | 15 | completion (2 TODOs) | Two writers at the same time, small files, compaction, snapshot expiry, orphan files |
| 4 | 20 | completion (2 TODOs) | Write-audit-publish (WAP) with a **branch**, a data-quality gate, a quarantine table, a **tag** |
| 5 | 15 | experiment | CSV vs Parquet vs Iceberg: size, time and bytes downloaded, **predict first** |
| 6 | 5 | reading | The same ideas on Google Cloud (map) |
| 7 | open | open task | Choose one (§7) |

Every script prints `[OK]` when your value matches the reference, `[!!]` when it does not, and `[ ]` when a TODO is still empty. A `TODO` stops the script with a message: fill it in and run the script again.

- **Progress line.** At the end of every run, the script prints where you are, for example `Part 2: 3 / 5 TODOs filled · still open: 2.6, 2.7 · checks: 4 right, 0 wrong, 1 empty, 3 not reached`, then on a new line `Part 2: 50% right · ✗ not done yet: fill TODO 2.6, 2.7`. The percentage counts **right checks only** (wrong, empty and not reached = not right); only `Part 2: 100% right · ✓ done, go to Part 3` means the part is done.
- **Automatic catch-up.** A part script first checks that the lake is in the state that part starts from. If not (a previous part not finished, a part run twice, tables lost after `docker compose down`), it says so in one line and asks `Run python catchup.py N now? [Y/n]`: press Enter to reset the lake to the start of the part (about 20 s), or `n` to stop without changing anything. Parts 2, 3 and 4 change the table, so running them again always goes through this catch-up; that is expected.
- **Answers.** `ANSWERS.md` (in this folder) has an answer for every question and every TODO, one per id, folded: open it **only after you tried**.
- **Answer format of the written questions** (not machine-checked): write your answer in your notes, in one to three sentences of your own; when a question asks *how many*, *how long* or *which*, give the number with its unit (e.g. `12 files`, `≈ 30 s`) or the exact name as the tool prints it; then compare with `ANSWERS.md`.

> **Telecom Paris 2027: what to do.** **Parts 0–5 recommended, Part 6 to read (5 min), Part 7 optional.** Nothing is graded and there is no deadline. Parts 0–4 are done in class, over two sessions:
> - **Mon 04/01:** Parts 0–1 (about 30 min, right after the lakehouse lecture).
> - **Fri 22/01:** Parts 2–4 (about 60 min). Everybody starts with `python catchup.py 2` (see "Keep your lakehouse for 22/01" below).
> - **At home, no deadline (easiest after 22/01):** Part 5 (recommended, 15 min, predict then measure), Part 6 (to read, 5 min) and Part 7 (optional: one open task, if you want to go further). `python catchup.py 5` puts the lake at the start of Part 5.
> - **Get the lab: at home, before Mon 04/01.** The e-mail sent two days before the session gives the repository link and these commands; the first build downloads about 1.5 GB, so do it on your home network, not on the school Wi-Fi. On your laptop (Windows: in the Ubuntu WSL 2 terminal):
>   ```bash
>   git clone https://github.com/grooptown-data-courses/data-labs-2027 && cd data-labs-2027/lakehouse-lab-2027
>   unzip dataset/velib-lab-data.zip -d student/data
>   docker compose up -d --build                     # about 1.5 GB the first time (5 to 20 min)
>   python3 tools/check_setup.py                     # must end with READY
>   docker compose stop                              # keeps everything until Mon 04/01
>   ```
>   On Mon 04/01: `git pull` (fixes, if any), then `docker compose up -d` and `python3 tools/check_setup.py` → `READY`.
> - **Other Docker stacks still running?** `check_setup.py` lists the containers of other labs or projects that are still up, with their memory (they share Docker's memory with the lab), and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them; `--yes` stops them without asking.
> - **Not READY before the session?** Reply to the e-mail with the output of `check_setup.py`. In class, a laptop that is still not READY works with a neighbour (two per laptop at most).
> - **Your laptop cannot run Docker?** Open the repository in **GitHub Codespaces** (*Code > Codespaces* on its GitHub page) before the session: the build runs on GitHub's network; same commands, same `READY`.
> - **You have not had Spark yet** (it comes on 03/02): before 22/01, read "Spark in 10 lines for this lab" below (3 min). Parts 0, 1 and 5 use no Spark at all.
> - Windows: run everything from the Ubuntu (WSL 2) terminal, with Docker Desktop on the WSL 2 backend.
> - Questions: `[CHANNEL: Thibaut fills in]`. Nothing of this lab touches a cloud account.

> **Keep your lakehouse for 22/01 (Telecom).**
> 1. At the end of 04/01, before you close your laptop: `docker compose stop` (in the `lakehouse-lab-2027` folder, on your laptop, not inside the container). This keeps your tables.
> 2. **Never** type `docker compose down` (it makes the catalog forget your tables), do not edit `compose.yaml`, and do not run `docker system prune` before 22/01.
> 3. On **Fri 22/01 before 08:30**: `docker compose up -d`, then `python3 tools/check_env.py` must print `READY`, then `docker compose exec lab bash`.
> 4. Inside the container, **everybody** runs `python catchup.py 2` (about 20 s): it puts every lake exactly at the start of Part 2, whatever happened since 04/01 (unfinished Part 1, `docker compose down`, lost tables). Nothing you did in Part 1 is graded, so you lose nothing.
> 5. Then `python part2_time_machine.py`: it runs steps 2.1–2.3 and stops at `TODO 2.4`.
> 6. **If Docker itself does not start any more** (new laptop, reinstalled Docker): redo the setup (`docker compose up -d --build`, then `python3 tools/check_env.py` → `READY`), then `python catchup.py 2`. Do it **before** 22/01: the first build downloads about 1.5 GB. Or open the lab in GitHub Codespaces (same steps).

**Lost or broken table?** Run `python catchup.py N` to reset the lake and replay everything up to the start of Part N (about 20 s). For example, `python catchup.py 3` lets you start Part 3.

**Keep the containers running.** The lab catalog keeps its list of tables inside its container: if the container is recreated (`docker compose down`, `up --force-recreate`, or after editing `compose.yaml`), all tables disappear from the catalog even though their files are still in the bucket. Use `docker compose stop` / `start` between sessions, and `python catchup.py N` if it happens anyway. (A production catalog stores this in a database.)

---

## Setup (build once at home, before the first session: about 1.5 GB)

```bash
cd lakehouse-lab-2027               # the folder of the student repository (git clone https://github.com/grooptown-data-courses/data-labs-2027)
unzip dataset/velib-lab-data.zip -d student/data   # student repository (or zip); gives student/data/raw/...
# (in the course repository the file is elsewhere: unzip ../pyspark-lab/dataset/velib-lab-data.zip -d student/data)
docker compose up -d --build        # 3 containers: s3, catalog, lab (about 1.5 GB the first time)
python3 tools/check_setup.py        # must end with READY
docker compose exec lab bash        # a shell inside the lab container, in /lab/work (= student/)
```

**Python versions.** On your laptop you only need `python3` **3.9 or newer** for the two check scripts in `tools/` (the stock macOS `python3` is fine; nothing to install). The lab scripts (`part*.py`, `catchup.py`) run **inside the container**, which has Python 3.12: run them there (`docker compose exec lab bash`), not on the laptop; they stop with a clear message on a Python older than 3.11. The optional `mesh-pair-task/` needs Python 3.10 or newer (its README).

The stack:

| Service | What it is | From your laptop |
|---|---|---|
| `s3` | SeaweedFS: an object store speaking the **S3 API**. It plays the role of AWS S3 or Google Cloud Storage. | S3 API on `localhost:18933`; file browser at http://localhost:18988/buckets/ |
| `catalog` | **Iceberg REST catalog**: it knows where the current metadata file of every table is. | http://localhost:18981/v1/config |
| `lab` | Python 3.12, Spark 4.1 + Iceberg 1.12, PyIceberg, DuckDB. | Spark UI on http://localhost:18940 while a script runs |

You edit the files in `student/` with your editor on the laptop, and you run them inside the container:

```bash
python part1_first_table.py
```

The `# %%` markers let VS Code or PyCharm run the scripts cell by cell, if you attach to the container.

The lab uses fake local-only keys (`lab-access-key` / `lab-secret-key-local-only`). Never put real cloud keys in this folder.

---

## Spark in 10 lines for this lab (read before Part 2 if you have never used Spark)

**Apache Spark** is a distributed SQL and DataFrame engine: on a cluster it splits a query into tasks that run on many machines. Here it runs on **one machine** (`local[2]` = 2 threads inside the `lab` container), but the code is the same as on a cluster. Parts 2–4 use it because Iceberg's most complete SQL lives in Spark: time travel (`VERSION AS OF`), the `CALL lake.system.*` procedures (rollback, compaction, snapshot expiry), `ALTER TABLE` evolution, and write-audit-publish branches. Compaction in particular has no PyIceberg equivalent (Part 7, option 3). Parts 0, 1 and 5 use DuckDB and PyIceberg instead.

Everything you need, already set up by `common.py` (the `lake` catalog is the default, so `fmt.station_status` means `lake.fmt.station_status`):

```python
from pyspark.sql import functions as F                                # column functions: F.col, F.lit, F.count...
from common import spark, sql                                         # spark() = the session; sql() = run + print
df = spark().sql("SELECT station_id, bikes FROM fmt.station_status")  # SQL -> a DataFrame. LAZY: nothing has run yet
df.show(5)                                                            # an ACTION: runs the query, prints 5 rows
n = spark().sql("SELECT count(*) FROM fmt.station_status").first()[0] # first row, first column -> a Python int
paths = [r.file_path for r in spark().sql("SELECT file_path FROM fmt.station_status.files").collect()]  # rows -> list
sql("SELECT snapshot_id, operation FROM fmt.station_status.snapshots")  # metadata tables: .snapshots .history .files .refs
busy = spark().table("fmt.station_status").where(F.col("bikes") > 50)  # the same table as a DataFrame, filtered
print(busy.count(), "rows with more than 50 bikes")                   # count() is an action too
spark().conf.set("spark.sql.shuffle.partitions", "4")                 # a session setting (Part 4 uses spark.wap.branch)
```

Three things to remember:

- **SQL or DataFrame, same engine.** `spark().sql("...")` and `spark().table(...).where(...)` build the same plan. Iceberg's maintenance operations are SQL procedures: `sql("CALL lake.system.<procedure>(table => 'fmt.station_status', ...)")`.
- **Lazy until an action.** `sql()`/`where()` only describe the work; `show()`, `first()`, `collect()`, `count()` and writes run it. This is why Part 2.5 calls `.localCheckpoint()` (computes the rows once) before writing them back over the table they were read from.
- **Writing a DataFrame to Iceberg** uses the "V2" writer: `df.writeTo("fmt.some_table").append()`, `.overwrite(<condition>)`, `.createOrReplace()`. You will use one of them in TODO 2.5.

The Spark UI (http://localhost:18940) shows the jobs and stages while a script runs. The full Spark course comes later (Telecom: 03/02).

---

## Part 0: raw layer (10 min, worked example)

**Goal.** Put the raw Vélib' files on the object store exactly as they arrived, and query them in place, before any table exists: this is the raw (bronze) layer every later part starts from.

**New words.**
- **Object store / bucket:** a storage service reached through the S3 API (here SeaweedFS, in a container); a bucket is its top-level folder, and an *object* is one file in it, written whole or not at all.
- **Raw layer:** the files kept as the source sent them, never edited; every other layer can be rebuilt from it.
- **Schema-on-read:** the file has no declared schema; the engine (DuckDB here) guesses the columns when it reads it.

**Do.** Inside the container (`docker compose exec lab bash`), run `python part0_land_raw.py`. Nothing to fill in: read the code of each step (0.1 copy into the bucket, 0.2 SQL on the JSON files, 0.3 count files per folder) next to its output.

**You should see.**
- 0.1: `573 objects, 33,671,116 bytes` then `[OK] raw_objects = 573`.
- 0.2: a table with `polls` = **572** (one poll file is truncated and skipped), then a line `Without ignore_errors -> InvalidInputException … Malformed JSON …`: the same query breaks on that one file.
- 0.3: two day folders, `20261116` (293 files) and `20261117` (279 files), and a link to the SeaweedFS file browser: open it and find the folders.
- The progress lines `Part 0: worked example, no TODO · checks: 1 right, 0 wrong, 0 empty` and `Part 0: 100% right · ✓ done, go to Part 1`.

Then answer:

- **Q0.1:** Which DuckDB option stops one corrupt file from breaking the query? What is the price of using it?
- **Q0.2:** In the raw layer, what is a "table"? What prevents two jobs from writing half-finished files that a reader would see?

> Done? Check your answers in `ANSWERS.md`, Part 0 (open each answer only after you tried).

## Part 1: a table is files + metadata (20 min)

**Goal.** Turn Monday's polls into a real table, `fmt.station_status`, then open every file Iceberg wrote to see what a "table" is on an object store: a few small metadata files pointing at Parquet data files.

**New words** (in the order the script meets them).
- **Apache Iceberg table:** Parquet data files + metadata files that list them; readers never list folders, they follow the metadata.
- **Field ID:** a permanent number given to each column (1 = `polled_at`, 4 = `bikes`…); Iceberg finds a column by its ID, never by name or position.
- **Hidden partition:** a partition value *derived* from a column (`day(polled_at)`); queries filter on `polled_at` and never name the partition.
- **Catalog:** the service (here an Iceberg REST catalog) that stores, for each table name, only a **pointer** to its current metadata file.
- **Metadata file (JSON):** schema, partition spec and the list of **snapshots** (one snapshot = the table at one commit).
- **Manifest list / manifest (Avro):** a snapshot points to a manifest list, which points to manifests, which list the data files with their row counts and **column statistics** (min / max per column = *lower / upper bounds*).

**Do.** Run `python part1_first_table.py` (re-runnable: it recreates the tables). Steps 1.1, 1.2, 1.5 and 1.7 are worked; fill the three TODOs in `part1_first_table.py`, one at a time, and run the script again after each:

| Step | What to compute | Where the value is |
|---|---|---|
| **TODO 1.3** | `n_parquet` = number of Parquet data files of the table | the paths printed by `ls(...)` just above, ending in `.parquet` (a list comprehension on `ls("lake/warehouse/fmt/station_status", show=False)` works) |
| **TODO 1.4** | `total_records` = number of records of the table, as an `int` | the `summary` dict of the last snapshot, printed as `last snapshot summary:`; its values are **strings** |
| **TODO 1.6** | `files_to_open` = how many data files a query `bikes > 80` must open | the upper bound of column 4 (`bikes`) of **every** entry of `manifest["data_file"]`; decode it like the worked line above it |

<details><summary>Hint (TODO 1.6)</summary>

Loop over `manifest["data_file"]`, decode `entry["upper_bounds"][4]` with `int.from_bytes(..., "little", signed=True)`, and count the files whose upper bound is above 80. A file whose maximum is 46 cannot hold a row with 81 bikes.
</details>

Follow the chain on paper as you go: **catalog → metadata JSON → manifest list (Avro) → manifests (Avro) → Parquet data files**. Draw it. You will use the drawing in Part 3.

**You should see.**
- 1.1–1.2: `created ('fmt', 'station_status') at s3://lake/warehouse/fmt/station_status`, then `[OK] day1_rows = 56808` and `[OK] station_info_rows = 198`.
- 1.3: the metadata pointer, 6 files under `station_status/` (2 Parquet in two `polled_at_day=` folders, 2 metadata JSON, 2 Avro), then `[OK] day1_parquet_files = …` once TODO 1.3 is right (`[ ]` while empty, `[!!]` when wrong).
- 1.4: the snapshot summary (`'operation': 'append'`), then `[OK] snapshot_total_records = …`.
- 1.5: one manifest with `added_files_count` 2, and one line per data file: **2 375** rows for 15/11 and **54 433** rows for 16/11.
- 1.6: `column 4 (bikes) between 0 and 46` for the first file, then `[OK] files_to_open_bikes_gt_80 = …`.
- 1.7: DuckDB reads the same table through the same catalog: one Paris day, 2026-11-16, **56 808** rows.
- Finally `Part 1: 3 / 3 TODOs filled · checks: 5 right, 0 wrong, 0 empty` and `Part 1: 100% right · ✓ done, go to Part 2`.

Then answer:

- **Q1.5:** Why are there two levels (manifest list, then manifests) instead of one list of files?
- **Q1.6:** Which query can be answered without opening any data file? Which statistics make it possible?
- **Q1.7:** The table holds one Paris day but two partitions. Why? (Hint: the `day()` transform works on UTC timestamps.)

> Done? Check your answers in `ANSWERS.md`, Part 1 (open each answer only after you tried).

## Part 2: the time machine (25 min)

**Goal.** Tuesday's data arrives, then someone breaks the table with a bad overwrite: get the data back without a backup (time travel, rollback), redo the overwrite the right way, then change the schema and the partitioning without rewriting a single data file.

**New words** (in the order the script meets them).
- **Staging table:** a scratch table (`staging.*`) where a batch is prepared before it is written into the real table.
- **Snapshot / commit:** every write makes a new snapshot of the table; the old ones stay readable until they are expired (Part 3.5).
- **Static `INSERT OVERWRITE`:** without a `PARTITION` clause, Spark's default mode replaces **the whole table** with the rows of the query.
- **Time travel:** reading the table as it was at an older snapshot: `SELECT … FROM t VERSION AS OF <snapshot_id>` (or `TIMESTAMP AS OF '<time>'`).
- **Rollback:** making an older snapshot the current one again; only the pointer of `main` moves (metadata only, no data file copied).
- **Iceberg procedure:** a maintenance operation called in SQL: `CALL lake.system.<procedure>(…)`.
- **Overwrite by filter:** replace only the rows that match a condition: `df.writeTo("<table>").overwrite(<condition>)` (Spark "V2" writer).
- **Schema evolution:** adding, renaming or dropping a column in the metadata only; old files keep their column **field IDs** (Part 1).
- **Partition evolution:** a new partition spec for the data written from now on; old files keep the old spec, and each spec has a **spec id** (0, 1…).

**Do.** Inside the container, `python part2_time_machine.py`. Steps 2.1 and 2.2 are worked (read the SQL next to its output: the accident is on purpose). The script stops at the first empty TODO: fill it, run again (it offers `python catchup.py 2` first because the table changed: answer `Y`), and so on:

| Step | What to write | Skeleton or where the value is |
|---|---|---|
| **TODO 2.3** | `rows_before` = number of rows of the table **just before the accident** | `spark().sql(f"SELECT count(*) FROM fmt.station_status VERSION AS OF ___").first()[0]`, with the snapshot id kept in `before_accident` |
| **TODO 2.4** | `rollback_sql` = the SQL that makes that snapshot current again | `"CALL lake.system.rollback_to_snapshot('___', ___)"`: the table name, then the snapshot id |
| **TODO 2.5** | write `rerun` (Monday, re-read) back over **Monday only** | replace the `pass` line by `rerun.writeTo("___").overwrite(___)`; the condition is the column expression `monday` defined just above |
| **TODO 2.6** | `rename_sql` = rename the column `docks` to `docks_available` | `"ALTER TABLE ___ RENAME COLUMN ___ TO ___"` |
| **TODO 2.7** | `n_specs` = how many partition specs the table knows now | `catalog().load_table("fmt.station_status").specs()` is a dict `{spec_id: spec}`: count it |

**You should see.**
- 2.1: `staged rows: 10888`, then `[OK] rows_after_append = 67696` and a snapshots table with two `append` lines.
- 2.2: `[OK] rows_after_accident = 56808`: the table lost Tuesday night; a third snapshot `overwrite` with `deleted` = 67696.
- 2.3: `[OK] rows_time_travel = …` once TODO 2.3 is right, then a second count by timestamp, one second after the first commit: **56 808** (the table at its first snapshot).
- 2.4: the procedure prints `previous_snapshot_id` (the accident) and `current_snapshot_id` (the snapshot before it), then `[OK] rows_after_rollback = 67696`; `.history` shows the accident with `is_current_ancestor = false`.
- 2.5: `[OK] rows_after_overwrite_by_filter = 67696` and a new `overwrite` snapshot with `added` = `deleted` = 56808 (Monday replaced, Tuesday night kept).
- 2.6: `[OK] data_files_rewritten_by_schema_change = 0`, rows with `docks_available` and an empty `source_file`, and the schema of an old Parquet file where field 6 is still called **`docks`**.
- 2.7: the `.files` table with four files of spec **0** (day partitions) and one file of spec **1** (1 188 rows, month partition), then `[OK] partition_specs = …` and `[OK] rows_end_of_part2 = 68884`.
- Finally `Part 2: 5 / 5 TODOs filled · checks: 8 right, 0 wrong, 0 empty` and `Part 2: 100% right · ✓ done, go to Part 3`.

Then answer:

- **Q2.2:** After the accident, which files were deleted from the bucket? (Look with `ls()` or the file browser.)
- **Q2.4:** Run a rollback, then look at `fmt.station_status.history`: is the bad snapshot gone? Is the rollback itself a new snapshot?
- **Q2.5:** Why would `partitionOverwriteMode=dynamic` have been wrong here? (Hint: Q1.7.)
- **Q2.6:** The old Parquet files still contain a column named `docks`. How does Iceberg read them as `docks_available`? What would happen with Hive-style tables that match columns by name?
- **Q2.7:** After the partition change, which files does a filter on 16 November read? Do you need to rewrite the old files?

> Done? Check your answers in `ANSWERS.md`, Part 2 (open each answer only after you tried).

## Part 3: writers and files (15 min)

**Goal.** See what happens when two jobs write the same table at the same time, then fix the "small files" that frequent writes leave behind: compaction, snapshot expiry and orphan files, the routine maintenance of every lakehouse table.

**New words** (in the order the script meets them).
- **Writer:** a job that loads the table, writes Parquet files, then asks the catalog to commit; here two PyIceberg clients play two jobs on two machines.
- **Optimistic concurrency:** writers do not lock the table; the catalog accepts a commit only if the table has not changed since the writer loaded it, otherwise it answers **409** and the writer must retry on the new snapshot.
- **Conflict:** a retry that is not safe, because the other writer changed rows this commit depends on; the writer then raises an exception instead of committing.
- **Small files:** many tiny data files (one per micro-batch): every query must open each of them, and the metadata grows.
- **Compaction:** rewriting many small data files into a few bigger ones (procedure `rewrite_data_files`); a new snapshot, same rows.
- **Snapshot expiry:** forgetting old snapshots (procedure `expire_snapshots`) and deleting the files that only they used; time travel to them is then gone.
- **Orphan file:** an object in the table folder that no snapshot references (for example the file of a failed write); procedure `remove_orphan_files`.

**Do.** `python part3_writers_and_files.py` (it offers `python catchup.py 3` when the lake is not at the start of Part 3). Steps 3.1, 3.3, 3.5 and 3.6 are worked; fill the two TODOs:

| Step | What to write | Skeleton or where the value is |
|---|---|---|
| **TODO 3.2** | `b_outcome` = what happened to writer B | the line `B was stopped: <exception type> - …` printed just above: copy the exception type as a string (`'committed'` if no such line) |
| **TODO 3.4** | `compaction_sql` = compact the table | `"CALL lake.system.rewrite_data_files(table => '___')"` |

**You should see.**
- 3.1: both writers start from the same snapshot; A commits, then `Commit failed due to a concurrent update, retrying (1/4)` and B commits too: the retry was safe (two appends).
- 3.2: a `UserWarning` and a retry line, then `B was stopped: … - Added data files were found matching the filter …`, then `[OK] conflict_outcome = …` once TODO 3.2 is right, and `[OK] rows_after_conflict_demo = 68884` (the three test rows deleted again).
- 3.3: `data files before: 5`, then `[OK] data_files_after_micro_batches = 16`: spec 1 now has **12** files of about **7.5 KB** each; `[OK] rows_after_micro_batches = 81950`.
- 3.4: the procedure reports **12** files rewritten into **1**, then `[OK] data_files_after_compaction = 5` (the 4 day files of spec 0 + 1 month file) and a last snapshot `replace` with `added_files` 1, `removed_files` 12.
- 3.5: `objects under data/: 25 -> 6` and `[OK] snapshots_after_expire = 1`.
- 3.6: one data object not referenced by the table, then `remove_orphan_files refused: Cannot remove orphan files with an interval less than 24 hours…`, then `[OK] orphan_data_files = 1`.
- Finally `Part 3: 2 / 2 TODOs filled · checks: 7 right, 0 wrong, 0 empty` and `Part 3: 100% right · ✓ done, go to Part 4`.

Then answer:

- **Q3.1:** Both appends succeeded although B started from a stale snapshot. Who detected the conflict, and why could it be solved automatically?
- **Q3.2:** Why could B's overwrite not be solved automatically? What does "optimistic concurrency" mean here?
  - Note: the error message ends with `for snapshots set()!`. Ignore the empty set: PyIceberg 0.12 forgets to list the snapshot IDs there, but the conflict is real. Read the exception type and the first part of the message.
- **Q3.4:** After compaction the old small files are no longer in the table. Are they still in the bucket? Why?
- **Q3.5:** After `expire_snapshots`, can you still time travel to the accident of Part 2? Try it. What is the trade-off?
- **Q3.6:** Who wrote the orphan file? Why does Iceberg refuse to delete orphan files younger than 24 hours?

> Done? Check your answers in `ANSWERS.md`, Part 3 (open each answer only after you tried).

## Part 4: write, audit, publish (20 min)

**Goal.** Tuesday afternoon arrives **raw**, with bad rows in it: write it where no dashboard can see it, check it with a data-quality gate, move the bad rows aside, and only then publish it to everyone in one atomic step.

**New words** (in the order the script meets them).
- **Write-audit-publish (WAP):** write a batch out of sight, audit it, publish it only if the audit passes.
- **Branch:** a named, independent line of snapshots of the same table (like a git branch); `main` is the branch every reader sees. Spark reads a branch as the table `fmt.station_status.branch_<name>`.
- **`spark.wap.branch`:** a session setting; while it is set, the writes of the session go to that branch, not to `main`.
- **Data-quality gate:** a set of rules; the number of rows that break one of them must be **0** before publishing.
- **Quarantine table:** a table that keeps the rejected rows and the reason, so nothing is silently lost.
- **Fast-forward:** moving `main` to the last snapshot of the branch (procedure `fast_forward`): metadata only, atomic.
- **Tag:** a fixed name on one snapshot (for example a published version); tagged snapshots are kept by `expire_snapshots`.

**Do.** `python part4_write_audit_publish.py` (it offers `python catchup.py 4` when the lake is not at the start of Part 4). Steps 4.1 and 4.4 are worked; fill the two TODOs:

| Step | What to write | Skeleton or where the value is |
|---|---|---|
| **TODO 4.2** | the third rule of the gate, `"over_capacity"`: more bikes at the station than its capacity | a SQL condition like the two rules above it, on `s` (the row of the batch) and `i` (its station in `fmt.station_info`, which has a `capacity` column): `"s.___ > i.___"` |
| **TODO 4.3** | `delete_sql` = delete from the **branch** (not from `main`) the rows now in `fmt.station_status_rejected` | `f"DELETE FROM {on_branch} t WHERE EXISTS (SELECT 1 FROM fmt.station_status_rejected r WHERE r.station_id = t.station_id AND r.___ = t.___)"`: a row is one station at one poll time |

**You should see.**
- 4.1: `staged rows (not validated): 28800`, then `[OK] rows_main_during_audit = 81950` and `[OK] rows_branch_before_gate = 110750`; `.refs` lists two branches, `audit_20261117` and `main`, on different snapshots; a dashboard still sees **81 950** rows.
- 4.2: the bad rows per reason: `negative_value` **4**, `over_capacity` **6**, `unknown_station` **288**, then `[OK] gate_bad_rows = 298` and `GATE: FAIL -> do NOT publish`.
- 4.3: `[OK] rows_quarantined = 298`, an empty table of reasons, `[OK] gate_bad_rows_after_fix = 0` and `[OK] rows_main_still = 81950` (`main` untouched).
- 4.4: `fast_forward` prints `main` with its previous and new snapshot, then `[OK] rows_after_publish = 110452` (= 110 750 − 298); `.refs` shows `main` (branch) and `published-2026-11-17` (tag) on the same snapshot; `[OK] rows_tag = 110452`.
- Finally `Part 4: 2 / 2 TODOs filled · checks: 8 right, 0 wrong, 0 empty` and `Part 4: 100% right · ✓ done, go to Part 5`.

Then answer:

- **Q4.1:** During the audit, what do readers of `main` see? What would they have seen if the batch had been written to `main` and then deleted?
- **Q4.4:** A tag is a named snapshot. Why does `expire_snapshots` not delete it? What would you use tags for in a real platform?
- **Q4.5:** Name two things that a gate on a branch gives you and a gate on a staging table does not.

> Done? Check your answers in `ANSWERS.md`, Part 4 (open each answer only after you tried).

## Part 5: what does the format change? (15 min, predict, then measure)

**Goal.** Store the same 1.1 million rows as CSV, as one Parquet file and as an Iceberg table on the object store, and measure what the format changes in size, time and **bytes downloaded**: the number a cloud bill is made of.

**New words.**
- **Bytes downloaded:** what the engine (DuckDB) actually reads from the object store over HTTP for one query; the script counts them from DuckDB's HTTP log.
- **Columnar format:** Parquet stores each column apart, so a query reads only the columns it uses.
- **Row group statistics:** min / max of each column per block of rows in a Parquet file; a block whose range cannot match the filter is skipped.
- **Partition and file pruning (Iceberg):** the manifests (Part 1) give the partition and the column bounds of every file, so whole files are skipped before any data is read.
- **Median of 3:** each query runs three times on a fresh connection (no cache); the middle time is kept.

**Do.**

**5.0. Before running anything, fill in this table with your predictions:**

| Query | CSV | Parquet | Iceberg |
|---|---|---|---|
| Size on the object store (MB) | | | |
| Q1, all rows, 2 columns: MB downloaded | | | |
| Q2, one day and one station: MB downloaded | | | |
| Fastest for Q2 (rank 1–3) | | | |

Then run `python part5_format_experiment.py` (re-runnable, 1–2 min; it offers `python catchup.py 5` when the lake is not at the start of Part 5). Steps 5.1 and 5.3 are worked; fill one TODO:

| Step | What to write | Where the value is |
|---|---|---|
| **TODO 5.2** | `csv_over_parquet` = how many times smaller than the CSV the Parquet file is, rounded to 1 decimal | the sizes are in the dict `sizes` (bytes per format), printed just above in MB: `round(sizes["___"] / sizes["___"], 1)` |

**You should see** (sizes are stable; times vary from one laptop to another and between runs, ±30%: the orders of magnitude are what matter).
- 5.1: `[OK] bench_rows = 1104520` (10 shifted copies of the 2 days).
- 5.2: CSV **1** object of about **57 MB**, Parquet **1** object of about **2.6 MB**, Iceberg about **26** objects (data + metadata) of about **2 MB** in total, then `CSV / Parquet size ratio: …` once TODO 5.2 is filled.
- 5.3: a table of 6 lines (2 queries × 3 formats); the CSV is downloaded **whole** for both queries (about 57 MB); Parquet and Iceberg download about **1 MB** for Q1 and well under **1 MB** for Q2, Iceberg the least on Q2. Then `[OK] q2_same_answer_all_formats = True`.
- Finally `Part 5: 1 / 1 TODOs filled · checks: 2 right, 0 wrong, 0 empty` and `Part 5: 100% right · ✓ done, Parts 6 and 7 are in LAB.md`.

Compare with your predictions of 5.0, then answer:

- **Q5.3:** Using the words *column*, *row group statistics* and *manifest*, explain why Q1 downloads much less from Parquet and Iceberg than from CSV, and why Q2 downloads less from Iceberg than from the single Parquet file.
- **Q5.4:** On a cloud bill, which columns of your results table do you pay for, and for which service? Why is the Iceberg time on Q1 a bit higher than the Parquet time?

> Done? Check your answers in `ANSWERS.md`, Part 5 (open each answer only after you tried).

## Part 6: the same ideas on Google Cloud (read only, 5 min)

Nothing to run, and no cloud account needed. Product names were checked on the official Google Cloud documentation on 2026-11-25 and again on 2026-11-26. Google renamed several products in 2026, so older slides and blogs use the old names in brackets.

| In this lab | On Google Cloud | Notes |
|---|---|---|
| SeaweedFS bucket (S3 API) | **Cloud Storage** bucket | Iceberg data in `/data` and metadata in `/metadata` of a bucket you own |
| Iceberg REST catalog (`catalog` container) | **Lakehouse runtime catalog** (replaces BigLake metastore, now "classic" and legacy) | Implements the Iceberg REST catalog API at `https://biglake.googleapis.com/iceberg/v1/restcatalog` (regional endpoints exist too), usable by Spark, Flink and Trino. It can **vend credentials**, so readers need no direct bucket access. |
| An Iceberg table written by Spark or PyIceberg | **Apache Iceberg managed tables** in BigQuery (older docs: "BigLake tables for Apache Iceberg in BigQuery") | Parquet in your bucket, written with BigQuery DML. Only BigQuery may modify them: another engine writing files there makes the table unreadable. |
| DuckDB reading `iceberg_scan(metadata.json)` | **Apache Iceberg external tables** (read only) | Still exist, but Google no longer recommends them for most uses: use the runtime catalog instead |
| `VERSION AS OF` / `TIMESTAMP AS OF` | `FOR SYSTEM_TIME AS OF` | A time-travel window of 2–7 days (7 by default). It is not an unlimited history of tagged snapshots. |
| `rewrite_data_files`, `expire_snapshots` (Part 3) | Automatic storage optimization (managed tables) | Compaction, clustering and garbage collection are run for you, and billed separately |
| Schema evolution (Part 2.6) | Supported (add, drop, rename columns…) | |
| **Partition evolution** (Part 2.7) | **Not supported** on managed tables | Partitions only on DATE / DATETIME / TIMESTAMP at hour, day, month or year |
| Branches, tags, WAP (Part 4) | Not documented for managed tables | The closest equivalent: a data-quality scan plus an orchestrator step that blocks the publish |
| Data-quality gate (Part 4.2) | **Auto data quality** in **Knowledge Catalog** (formerly Dataplex Universal Catalog) | Rules with thresholds give a pass/fail result and alerts. Blocking the pipeline is up to your orchestrator. |
| Bytes downloaded (Part 5) | On-demand BigQuery = **bytes processed** | For Iceberg managed tables, storage is billed at Cloud Storage rates |

Sources (official, opened 2026-11-25):

- docs.cloud.google.com/bigquery/docs/iceberg-tables
- …/bigquery/docs/about-blms
- …/bigquery/docs/blms-rest-catalog
- …/bigquery/docs/iceberg-external-tables
- …/bigquery/docs/time-travel
- …/dataplex/docs/auto-data-quality-overview
- cloud.google.com/bigquery/pricing

- **Q6.1:** Which three things you did today have no direct equivalent on BigQuery managed Iceberg tables? What would you do instead?

> Done? Check your answers in `ANSWERS.md`, Part 6 (open each answer only after you tried).

## Part 7: open task (choose one; optional, at home or with extra time)

Write a short `part7_<topic>.py` and 10 lines in a `NOTES.md`: what you did, what you measured, and what you would decide.

1. **A gold table behind a gate:** build `agg.station_hourly` (average bikes per station and hour) from `fmt.station_status` with `MERGE INTO`, written on a branch, checked by a gate (e.g. no hour with more bikes than the capacity), then published and tagged. Make it re-runnable (idempotent).
2. **Sort to skip:** add a sort order on `station_id` (`ALTER TABLE … WRITE ORDERED BY station_id`), rewrite the data files (`rewrite_data_files` with `strategy => 'sort'`), then measure the bytes downloaded by Q2 of Part 5 on that table again. Explain the result with the column statistics of Part 1.6.
3. **No Spark at all:** redo Parts 2.1, 2.4 and 4 (branch, gate, publish) with PyIceberg only (`table.manage_snapshots()`, `table.append(..., branch=...)`). What is missing compared with Spark? (Hint: compaction.)
4. **Concurrency for real:** run two `python` processes that append micro-batches in a loop to the same table at the same time. Count the retries (catalog 409s) and check that no row is lost.
5. **Merge-on-read vs copy-on-write:** delete 1% of the rows with `write.delete.mode` = `copy-on-write`, then with `merge-on-read`. Compare the files written, the time of the delete, and the read time afterwards.
6. **Format v3:** the tables of this lab use Iceberg format v2. Create a copy of one day of `fmt.station_status` in format v3 with Spark (`CREATE TABLE lake.bench.v3_status USING iceberg PARTITIONED BY (days(polled_at)) TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read') AS SELECT ...`), then:
   - read the **row lineage** columns `_row_id` and `_last_updated_sequence_number`;
   - delete one station and look at `lake.bench.v3_status.delete_files`: which file format holds the **deletion vector**?
   - read the table with Spark, PyIceberg and DuckDB: do the three engines agree?
   - create a table with a `VARIANT` column (`parse_json(...)`, then `variant_get(payload, '$.types.ebike', 'int')`), and try to load it with PyIceberg.

   Which of these features would you use in a real lake today, and what does the last test tell you about upgrading a shared table to v3?

> Hints and expected results for each option: `ANSWERS.md`, Q7.1–Q7.6 (option N = Q7.N).
