# Lakehouse lab: answers (open only after you tried)

One answer per question of `LAB.md` (`Q…`) and per TODO of the scripts (`TODO …`), with the same ids. Click a line to open it.
**Try first**: write your answer, run the script, read the `[OK]` lines; then compare. You learn much more from a wrong guess you correct than from reading the answer first. Nothing in this lab is graded.

The numbers are those of the reference run; times change from one laptop to another (±30%).

## Part 0: raw layer

<details><summary>Q0.1: the DuckDB option that survives a corrupt file, and its price</summary>
<!-- answer: written -->

`ignore_errors = true` (with `format = 'newline_delimited'`) lets the query run despite the 2 truncated JSON files. The price: it is **silent**. Nothing tells you which file or how many rows were dropped; count rows per file (`filename = true`) to find them. Without it, the query fails on `station_status_20261116T083500.json`.
</details>

<details><summary>Q0.2: what is a "table" in the raw layer?</summary>
<!-- answer: written -->

Only a **naming convention**: a folder and the files in it. Nothing makes a write atomic: a reader listing the folder while a job writes sees a partial set of files, and two jobs can interleave their files. Nothing prevents it. This is what a table format adds: new files become visible only through **one atomic swap** of a metadata pointer in the catalog.
</details>

## Part 1: a table is files + metadata

<details><summary>TODO 1.3: number of Parquet data files</summary>

```python
n_parquet = sum(1 for p, _ in ls("lake/warehouse/fmt/station_status", show=False) if p.endswith(".parquet"))
```

→ **2** (one per partition, see Q1.7).
</details>

<details><summary>TODO 1.4: records in the snapshot summary</summary>

```python
total_records = int(snap["summary"]["total-records"])
```

→ **56,808** (summary values are strings, hence `int`).
</details>

<details><summary>Q1.5: why two levels (manifest list, then manifests)?</summary>
<!-- answer: written -->

- Manifests are **reused** between snapshots: an append writes one new manifest and one new manifest list that also points to the old manifests. With a single list, every commit would rewrite the entry of every file of the table (millions on a big table).
- The manifest list stores the **partition range of each manifest**, so a reader skips whole manifests without opening them.
</details>

<details><summary>TODO 1.6: files to open for <code>bikes > 80</code></summary>

```python
files_to_open = sum(1 for e in manifest["data_file"] if int.from_bytes(e["upper_bounds"][4], "little", signed=True) > 80)
```

→ **0**: the maximum of `bikes` (column id 4) is ≤ 80 in both files.
</details>

<details><summary>Q1.6: a query answered without opening any data file</summary>
<!-- answer: written -->

- `... WHERE bikes > 80`: the **upper bound** of `bikes` in every file is ≤ 80, so the answer ("no row") comes from the manifest alone.
- `SELECT count(*)` with no filter: the **record_count** of each file (or `total-records` of the snapshot).

The statistics: per data file and per column, **lower / upper bounds** (min / max), null counts, value counts, and the file's record count, all stored in the **manifest**.
</details>

<details><summary>Q1.7: one Paris day, two partitions. Why?</summary>
<!-- answer: written -->

The `day()` transform works on **UTC** timestamps. In November Paris is UTC+1, so Monday 16/11 in Paris = 15/11 23:00 UTC → 16/11 23:00 UTC. The table therefore has `polled_at_day=2026-11-15` (2,375 rows: 00:00–01:00 Paris) and `polled_at_day=2026-11-16` (54,433 rows). DuckDB, asked for the Paris day, sees one day of 56,808 rows. Readers filter on `polled_at` and never see the partitions (hidden partitioning), but a partition "day" is a UTC day.
</details>

## Part 2: the time machine

<details><summary>Q2.2: which files did the accident delete from the bucket?</summary>
<!-- answer: written -->

**None.** The overwrite wrote a new snapshot that simply **no longer references** the old files; they stay in `data/` because the previous snapshot still points to them. That is why time travel (2.3) and rollback (2.4) work. Files are only deleted when snapshots are expired (Part 3.5).
</details>

<details><summary>TODO 2.3: count before the accident</summary>

```python
rows_before = spark().sql(f"SELECT count(*) FROM fmt.station_status VERSION AS OF {before_accident}").first()[0]
```

→ **67,696**.
</details>

<details><summary>TODO 2.4: rollback</summary>

```python
rollback_sql = f"CALL lake.system.rollback_to_snapshot('fmt.station_status', {before_accident})"
```

→ 67,696 rows.
</details>

<details><summary>Q2.4: is the bad snapshot gone? Is the rollback a new snapshot?</summary>
<!-- answer: written -->

The bad snapshot is **not gone**: it is still in `.snapshots`, and `.history` shows it with `is_current_ancestor = false`. The rollback is **not a new snapshot**: `.history` gets a new line with the **old** snapshot id made current again. Only the pointer of `main` moved (metadata only). Careful: a rollback restores the data, not the current schema or partition spec.
</details>

<details><summary>TODO 2.5: overwrite by filter</summary>

```python
rerun.writeTo("fmt.station_status").overwrite(monday)
```

→ **67,696** rows: Monday replaced, Tuesday night untouched.
</details>

<details><summary>Q2.5: why would <code>partitionOverwriteMode=dynamic</code> have been wrong?</summary>
<!-- answer: written -->

Dynamic overwrite replaces **every partition present in the new data, whole**. The Monday rows touch 2 UTC partitions (Q1.7), and the partition `2026-11-16` also holds the **Tuesday 00:00–01:00 Paris** rows appended in 2.1 (16/11 23:00–24:00 UTC, 2,376 rows). Dynamic mode would replace that partition with Monday rows only: those Tuesday rows would be **lost**. The overwrite **by filter** on `polled_at` replaces exactly the rows of the filter.
</details>

<details><summary>TODO 2.6: rename the column</summary>

```python
rename_sql = "ALTER TABLE fmt.station_status RENAME COLUMN docks TO docks_available"
```

→ **0** data files rewritten.
</details>

<details><summary>Q2.6: how are old files with <code>docks</code> read as <code>docks_available</code>?</summary>
<!-- answer: written -->

Iceberg matches columns by **field id** (Part 1.1: `docks` is field 6), never by name. The rename only changes the name of field 6 in the table schema; old Parquet files still say `docks` with `field_id = 6` (see the `parquet_schema` output) and are read as `docks_available`. With **Hive-style tables or plain Parquet**, which match columns **by name**, the renamed column would read as **NULL** in every old file, unless you rewrite all the data.
</details>

<details><summary>TODO 2.7: number of partition specs</summary>

```python
n_specs = len(catalog().load_table("fmt.station_status").specs())
```

→ **2**. End of Part 2: **68,884** rows.
</details>

<details><summary>Q2.7: which files does a filter on 16 November read? Rewrite needed?</summary>
<!-- answer: written -->

Each file is pruned **with its own spec**: old files with the day spec (spec 0), the new file with the month spec (spec 1, `polled_at_month = 682` = months since 1970-01, i.e. 2026-11). For 16 November (Paris time) the day files of `2026-11-15` and `2026-11-16` are read, the `2026-11-17` day file is skipped; the November month file matches its partition but is skipped by its `polled_at` min / max (17/11 only). **No rewrite is needed**: old and new layouts live side by side, and readers still just filter on `polled_at`.
</details>

## Part 3: writers and files

<details><summary>Q3.1: who detected the conflict of the two appends, and why was it solved automatically?</summary>
<!-- answer: written -->

The **REST catalog**. A commit is a **compare-and-swap** of the metadata pointer ("replace it if the current snapshot is still the one I started from"). B started from a stale snapshot, so the catalog refused with **HTTP 409** ("branch main has changed"). PyIceberg then reloaded the table, checked that its change still applies (two appends only add files and do not depend on each other's rows), **re-based** its append on A's snapshot and retried, which succeeded. B's Parquet file was reused: only the metadata was redone.
</details>

<details><summary>TODO 3.2: what happened to B?</summary>

```python
b_outcome = outcome
```

→ **`ValidationException`** (the value of `outcome` printed just above).
</details>

<details><summary>Q3.2: why could B's overwrite not be solved automatically? "Optimistic concurrency"?</summary>
<!-- answer: written -->

B's overwrite **depends on what B read**: "replace all rows of station 3" was decided on a stale view, and A has just added a row that matches the same filter. Re-basing would silently delete A's row, so the validation refuses (`ValidationException: Added data files were found matching the filter…`). **Optimistic concurrency**: no locks; every writer works on its own snapshot, and conflicts are checked **at commit time**; then the writer retries (when the operations do not interfere, like two appends) or fails (when they do).
</details>

<details><summary>TODO 3.4: compaction</summary>

```python
compaction_sql = "CALL lake.system.rewrite_data_files(table => 'fmt.station_status')"
```

→ **16 → 5** data files, same 81,950 rows.
</details>

<details><summary>Q3.4: after compaction, are the old small files still in the bucket?</summary>
<!-- answer: written -->

**Yes.** Compaction is a new snapshot that references the new big file instead of the small ones, but the **older snapshots still reference the small files** (time travel). They can only be deleted when those snapshots are expired (3.5).
</details>

<details><summary>Q3.5: after <code>expire_snapshots</code>, can you time travel to the accident?</summary>
<!-- answer: written -->

**No.** Only 1 snapshot is left and 19 unreferenced data files were deleted (25 → 6 objects under `data/`), so `VERSION AS OF <the accident's snapshot>` fails. Trade-off: **storage cost and real deletion** (e.g. a GDPR delete is only complete when the files holding the row are gone) **vs history** (time travel, rollback, audit). Platforms usually keep a few days of snapshots.
</details>

<details><summary>Q3.6: who wrote the orphan file? Why the 24-hour rule?</summary>
<!-- answer: written -->

**Writer B in 3.2.** A writer uploads its Parquet file **before** it commits; B's commit failed, so its file is in the bucket but in no snapshot. Iceberg refuses to delete orphans younger than **24 hours** because a file that looks orphaned may belong to a write **still in progress** (uploaded, not committed yet): deleting it would corrupt that commit.
</details>

## Part 4: write, audit, publish

<details><summary>Q4.1: what do readers of <code>main</code> see during the audit?</summary>
<!-- answer: written -->

**81,950 rows**, the whole time: the batch is only on the branch. With "write to `main`, then delete the bad rows", readers would have seen the 298 bad rows for a while, and the history of `main` would keep a snapshot with bad data in it (time travel to it, a job that read it).
</details>

<details><summary>TODO 4.2: the over-capacity rule</summary>

```python
RULES = {
    "unknown_station": "i.station_id IS NULL",
    "negative_value": "s.bikes < 0 OR s.docks_available < 0",
    "over_capacity": "s.bikes > i.capacity",
}
```

→ the gate finds **298** bad rows (288 `unknown_station`, 6 `over_capacity`, 4 `negative_value`).
</details>

<details><summary>TODO 4.3: delete the quarantined rows from the branch</summary>

```python
delete_sql = f"""DELETE FROM {on_branch} t WHERE EXISTS (
                   SELECT 1 FROM fmt.station_status_rejected r
                   WHERE r.station_id = t.station_id AND r.polled_at = t.polled_at)"""
```
→ 298 rows in quarantine, gate 0, `main` still 81,950; after the publish **110,452** rows, and the tag gives 110,452.
</details>

<details><summary>Q4.4: why does <code>expire_snapshots</code> not delete a tag? What are tags for?</summary>
<!-- answer: written -->

`expire_snapshots` never expires a snapshot that a **branch or tag** points to: refs are kept, with their own retention settings. You can check it yourself: `python catchup.py 5`, run `expire_snapshots`, then query `VERSION AS OF 'published-2026-11-17'`. Uses: a **published / audited** state ("the data of the monthly close"), **reproducing** a report or an ML training set, a fixed point for an auditor, a rollback target.
</details>

<details><summary>Q4.5: two things a gate on a branch gives you that a gate on a staging table does not</summary>
<!-- answer: written -->

Any two of: the publish is **atomic and free** (a pointer move, no copy); the bytes **audited are exactly the bytes published** (no second write); the history of `main` stays clean; other engines can read the branch for the audit; several batches can wait on separate branches, and a bad one is simply dropped.
</details>

## Part 5: what does the format change?

<details><summary>5.0: the prediction table, reference values</summary>
<!-- answer: written -->

There is no wrong prediction: what matters is the gap between your guess and the measure.

| Query | CSV | Parquet | Iceberg |
|---|---|---|---|
| Size on the object store (MB) | 56.6 | 2.6 | 2.0 (26 objects) |
| Q1, all rows, 2 columns: MB downloaded | 56.6 | 1.0 | 1.1 |
| Q2, one day and one station: MB downloaded | 56.6 | 0.13 | 0.07 |
| Fastest for Q2 (rank 1–3) | 3 (≈ 130 ms) | 1 (≈ 4 ms) | 2 (≈ 8 ms) |
</details>

<details><summary>TODO 5.2: CSV / Parquet size ratio</summary>

```python
csv_over_parquet = round(sizes["csv"] / sizes["parquet"], 1)
```

→ about **22** (22.1 in the reference run).
</details>

<details><summary>Q5.3: column, row group statistics, manifest</summary>
<!-- answer: written -->

- **Q1:** CSV is row-oriented text: to read 2 columns, every byte is downloaded (56.6 MB). Parquet stores each **column** in its own compressed chunks: only the 2 needed columns are downloaded (≈ 1 MB), for Parquet and for Iceberg (whose data files are Parquet).
- **Q2, Parquet:** one file, but its **row group statistics** (min / max per row group; the file is sorted by time) let DuckDB skip the row groups of the other days (0.13 MB).
- **Q2, Iceberg:** the **manifest** holds the partition and the column min / max of every data file, so 19 of the 20 daily files are skipped **before any of them is opened** (0.07 MB).
</details>

<details><summary>Q5.4: what you pay on a cloud bill; why Iceberg is a bit slower on Q1</summary>
<!-- answer: written -->

You pay the **size** (storage per GB-month) and the **bytes downloaded / scanned** (BigQuery on-demand bills bytes processed; object stores bill requests and egress). Time is billed only with compute-based pricing (slots, a Spark cluster). Iceberg is a bit slower on Q1 because it first reads its **metadata** (metadata JSON → manifest list → manifest: small requests one after the other) and then 20 files instead of 1; Q1 can skip nothing, so this metadata is pure overhead. On a big table the overhead stays the same while the skipping grows.
</details>

## Part 6: the same ideas on Google Cloud

<details><summary>Q6.1: three things with no direct equivalent on BigQuery managed Iceberg tables</summary>
<!-- answer: written -->

Any three of:
- **partition evolution** (2.7) → recreate the table with the new partitioning and copy the data;
- **branches, tags, write-audit-publish** (Part 4) → write to a staging table, run a data-quality scan, and let the orchestrator promote the data only if it passes;
- running **compaction / snapshot expiry** yourself (Part 3) → automatic storage optimisation does it for you (billed);
- **long time travel** (Part 2.3) → the window is 2–7 days; keep snapshots or exports for longer.
</details>

## Part 7: open task (optional)

<details><summary>Q7.1: a gold table behind a gate</summary>
<!-- answer: written -->

`MERGE INTO agg.station_hourly` on the key (station, hour) from an aggregate of `fmt.station_status`, written with `spark.wap.branch`, a gate "average bikes ≤ capacity" (join `fmt.station_info`), `fast_forward`, then `CREATE TAG`. Idempotent because MERGE matches on the key: run it twice, the row count must not change.
</details>

<details><summary>Q7.2: sort to skip</summary>
<!-- answer: written -->

On a copy written as many small files in random order, a query on one station must open (almost) every file; after `WRITE ORDERED BY station_id` + `rewrite_data_files(strategy => 'sort')`, each file holds a narrow range of `station_id`, so the min / max of Part 1.6 exclude almost all of them (measured on this stack: 80 of 80 files before, 4 of 92 after). Two traps: on a small table `rewrite_data_files` rewrites nothing with the defaults (add `options => map('rewrite-all', 'true')`); with one file per day the gain is inside the file (row groups), not in the number of files.
</details>

<details><summary>Q7.3: no Spark at all, what is missing?</summary>
<!-- answer: written -->

Branches, tags, appends on a branch, fast-forward and rollback all exist in PyIceberg (`manage_snapshots()`, `append(..., branch=...)`). What is missing: **compaction** (`rewrite_data_files`), orphan-file removal and the SQL procedures; PyIceberg's maintenance only has `expire_snapshots`.
</details>

<details><summary>Q7.4: concurrency for real</summary>
<!-- answer: written -->

Expect some commits to be refused (409) and retried automatically; at the end the row count must equal the sum of all batches: no row lost, none duplicated. Count the retries in the logs to see how often writers collided.
</details>

<details><summary>Q7.5: merge-on-read vs copy-on-write</summary>
<!-- answer: written -->

Copy-on-write rewrites every data file holding a deleted row: a slow delete, fast reads afterwards. Merge-on-read writes small delete files: a fast delete, but every read merges them until the next compaction. Choose by how often you delete vs how often you read.
</details>

<details><summary>Q7.6: format v3</summary>
<!-- answer: written -->

Row lineage gives `_row_id` 0, 1, 2… The **deletion vector** is stored in a **Puffin** file (`delete_files`: format `PUFFIN`). Spark, PyIceberg and DuckDB agree on the row count after the delete. A `VARIANT` column works in Spark, but **PyIceberg 0.12 cannot even load that table** (`Unsupported field type: 'variant'`). Lesson: upgrade a shared table to v3 only when **every engine that reads it** supports v3, or you lock a reader out.
</details>
