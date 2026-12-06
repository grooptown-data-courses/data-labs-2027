# Lab: a lakehouse on your laptop (open table formats, Apache Iceberg)

**Duration:** about 110 minutes, plus an open task at the end.

**What you need:** Docker (Docker Desktop or Docker Engine with Compose v2), about 3 GB of disk, and 4 GB of free RAM. Nothing runs in the cloud.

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

- **Progress line.** At the end of every run, the script prints where you are, for example `Part 2: 3 / 5 TODOs done (60%) · still open: 2.6, 2.7 · checks: 4 right, 0 wrong, 1 empty`.
- **Automatic catch-up.** A part script first checks that the lake is in the state that part starts from. If not (a previous part not finished, a part run twice, tables lost after `docker compose down`), it says so in one line and asks `Run python catchup.py N now? [Y/n]`: press Enter to reset the lake to the start of the part (about 20 s), or `n` to stop without changing anything. Parts 2, 3 and 4 change the table, so running them again always goes through this catch-up; that is expected.
- **Answers.** `ANSWERS.md` (in this folder) has an answer for every question and every TODO, one per id, folded: open it **only after you tried**.

> **Telecom Paris 2027: what to do.** **Parts 0–5 recommended, Part 6 to read (5 min), Part 7 optional.** Nothing is graded and there is no deadline. Parts 0–4 are done in class, over two sessions:
> - **Mon 04/01:** Parts 0–1 (about 30 min, right after the lakehouse lecture).
> - **Wed 20/01:** Parts 2–4 (about 60 min). Everybody starts with `python catchup.py 2` (see "Keep your lakehouse for 20/01" below).
> - **At home, no deadline (easiest after 20/01):** Part 5 (recommended, 15 min, predict then measure), Part 6 (to read, 5 min) and Part 7 (optional: one open task, if you want to go further). `python catchup.py 5` puts the lake at the start of Part 5.
> - **Get the lab:** clone the course's student repository, `git clone https://github.com/grooptown-data-courses/data-labs-2027` (or *Code > Download ZIP* on its GitHub page; the link is in the setup e-mail), then work in its `lakehouse-lab-2027/` folder. Later fixes: `git pull`. The dataset is in that folder (`dataset/velib-lab-data.zip`, see Setup).
> - **Set up at home before 04/01** (the setup e-mail gives the deadline): the first build downloads about 1.5 GB, so do it on your home network, not on the school Wi-Fi, and check that `python3 tools/check_env.py` prints `READY`. Nothing is installed in class.
> - **Your laptop cannot run Docker?** Open the lab in **GitHub Codespaces** (in the browser, from the student repository given in the setup e-mail): same commands, same `READY`. Do it before 04/01 too: the first start takes a few minutes.
> - **You have not had Spark yet** (it comes on 03/02): before 20/01, read "Spark in 10 lines for this lab" below (3 min). Parts 0, 1 and 5 use no Spark at all.
> - Windows: run everything from the Ubuntu (WSL 2) terminal, with Docker Desktop on the WSL 2 backend.
> - Questions: `[CHANNEL: Thibaut fills in]`. Nothing of this lab touches a cloud account.

> **Keep your lakehouse for 20/01 (Telecom).**
> 1. At the end of 04/01, before you close your laptop: `docker compose stop` (in the `lakehouse-lab-2027` folder, on your laptop, not inside the container). This keeps your tables.
> 2. **Never** type `docker compose down` (it makes the catalog forget your tables), do not edit `compose.yaml`, and do not run `docker system prune` before 20/01.
> 3. On **Wed 20/01 before 08:30**: `docker compose up -d`, then `python3 tools/check_env.py` must print `READY`, then `docker compose exec lab bash`.
> 4. Inside the container, **everybody** runs `python catchup.py 2` (about 20 s): it puts every lake exactly at the start of Part 2, whatever happened since 04/01 (unfinished Part 1, `docker compose down`, lost tables). Nothing you did in Part 1 is graded, so you lose nothing.
> 5. Then `python part2_time_machine.py`: it runs steps 2.1–2.3 and stops at `TODO 2.4`.
> 6. **If Docker itself does not start any more** (new laptop, reinstalled Docker): redo the setup (`docker compose up -d --build`, then `python3 tools/check_env.py` → `READY`), then `python catchup.py 2`. Do it **before** 20/01: the first build downloads about 1.5 GB. Or open the lab in GitHub Codespaces (same steps).

**Lost or broken table?** Run `python catchup.py N` to reset the lake and replay everything up to the start of Part N (about 20 s). For example, `python catchup.py 3` lets you start Part 3.

**Keep the containers running.** The lab catalog keeps its list of tables inside its container: if the container is recreated (`docker compose down`, `up --force-recreate`, or after editing `compose.yaml`), all tables disappear from the catalog even though their files are still in the bucket. Use `docker compose stop` / `start` between sessions, and `python catchup.py N` if it happens anyway. (A production catalog stores this in a database.)

---

## Setup (before the session if you can: the first build downloads about 1.5 GB)

```bash
cd lakehouse-lab-2027               # the folder of the student repository (git clone https://github.com/grooptown-data-courses/data-labs-2027)
unzip dataset/velib-lab-data.zip -d student/data   # student repository (or zip); gives student/data/raw/...
# (in the course repository the file is elsewhere: unzip ../pyspark-lab/dataset/velib-lab-data.zip -d student/data)
docker compose up -d --build        # 3 containers: s3, catalog, lab
python3 tools/check_env.py          # must end with READY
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

Run `python part0_land_raw.py` and read the code.

- **Q0.1:** Which DuckDB option stops one corrupt file from breaking the query? What is the price of using it?
- **Q0.2:** In the raw layer, what is a "table"? What prevents two jobs from writing half-finished files that a reader would see?

> Done? Check your answers in `ANSWERS.md`, Part 0 (open each answer only after you tried).

## Part 1: a table is files + metadata (20 min)

`python part1_first_table.py`. Fill TODOs 1.3, 1.4 and 1.6.

Follow the chain on paper as you go: **catalog → metadata JSON → manifest list (Avro) → manifests (Avro) → Parquet data files**. Draw it. You will use the drawing in Part 3.

- **Q1.5:** Why are there two levels (manifest list, then manifests) instead of one list of files?
- **Q1.6:** Which query can be answered without opening any data file? Which statistics make it possible?
- **Q1.7:** The table holds one Paris day but two partitions. Why? (Hint: the `day()` transform works on UTC timestamps.)

> Done? Check your answers in `ANSWERS.md`, Part 1 (open each answer only after you tried).

## Part 2: the time machine (25 min)

`python part2_time_machine.py`. If the lake is not at the start of Part 2 (for example the second time you run it, after filling a TODO), the script offers `python catchup.py 2` first: answer `Y`.

- **Q2.2:** After the accident, which files were deleted from the bucket? (Look with `ls()` or the file browser.)
- **Q2.4:** Run a rollback, then look at `fmt.station_status.history`: is the bad snapshot gone? Is the rollback itself a new snapshot?
- **Q2.5:** Why would `partitionOverwriteMode=dynamic` have been wrong here? (Hint: Q1.7.)
- **Q2.6:** The old Parquet files still contain a column named `docks`. How does Iceberg read them as `docks_available`? What would happen with Hive-style tables that match columns by name?
- **Q2.7:** After the partition change, which files does a filter on 16 November read? Do you need to rewrite the old files?

> Done? Check your answers in `ANSWERS.md`, Part 2 (open each answer only after you tried).

## Part 3: writers and files (15 min)

`python part3_writers_and_files.py` (it offers `python catchup.py 3` when the lake is not at the start of Part 3).

- **Q3.1:** Both appends succeeded although B started from a stale snapshot. Who detected the conflict, and why could it be solved automatically?
- **Q3.2:** Why could B's overwrite not be solved automatically? What does "optimistic concurrency" mean here?
  - Note: the error message ends with `for snapshots set()!`. Ignore the empty set: PyIceberg 0.12 forgets to list the snapshot IDs there, but the conflict is real. Read the exception type and the first part of the message.
- **Q3.4:** After compaction the old small files are no longer in the table. Are they still in the bucket? Why?
- **Q3.5:** After `expire_snapshots`, can you still time travel to the accident of Part 2? Try it. What is the trade-off?
- **Q3.6:** Who wrote the orphan file? Why does Iceberg refuse to delete orphan files younger than 24 hours?

> Done? Check your answers in `ANSWERS.md`, Part 3 (open each answer only after you tried).

## Part 4: write, audit, publish (20 min)

`python part4_write_audit_publish.py` (it offers `python catchup.py 4` when the lake is not at the start of Part 4).

- **Q4.1:** During the audit, what do readers of `main` see? What would they have seen if the batch had been written to `main` and then deleted?
- **Q4.4:** A tag is a named snapshot. Why does `expire_snapshots` not delete it? What would you use tags for in a real platform?
- **Q4.5:** Name two things that a gate on a branch gives you and a gate on a staging table does not.

> Done? Check your answers in `ANSWERS.md`, Part 4 (open each answer only after you tried).

## Part 5: what does the format change? (15 min, predict, then measure)

**5.0. Before running anything, fill in this table with your predictions:**

| Query | CSV | Parquet | Iceberg |
|---|---|---|---|
| Size on the object store (MB) | | | |
| Q1, all rows, 2 columns: MB downloaded | | | |
| Q2, one day and one station: MB downloaded | | | |
| Fastest for Q2 (rank 1–3) | | | |

Then run `python part5_format_experiment.py` (re-runnable). Fill TODO 5.2, then answer:

- **Q5.3:** Using the words *column*, *row group statistics* and *manifest*, explain why Q1 downloads much less from Parquet and Iceberg than from CSV, and why Q2 downloads less from Iceberg than from the single Parquet file.
- **Q5.4:** On a cloud bill, which columns of your results table do you pay for, and for which service? Why is the Iceberg time on Q1 a bit higher than the Parquet time?

The numbers vary from one laptop to another, and even between runs (±30% on times). The orders of magnitude are what matter.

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
