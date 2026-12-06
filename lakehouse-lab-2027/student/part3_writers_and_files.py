"""Part 3 (completion, 15 min): two writers at the same time, the small-files problem, compaction,
snapshot expiry. Engines: PyIceberg (the two writers) and Spark (maintenance procedures).

Run:  docker compose exec lab python part3_writers_and_files.py
To start Part 3 again from a clean state: `python catchup.py 3`.
"""
# %%
import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException

from common import catalog, check, ls, spark, sql, stage, start_part, title, todo

start_part(3)   # checks the lake is at the start of Part 3 (else offers `python catchup.py 3`); progress line at the end

title("3.1 TWO WRITERS: both load the table at the same snapshot, then both commit")
# Each writer has its own catalog client, like two jobs on two machines.
writer_a = catalog().load_table("fmt.station_status")
writer_b = catalog().load_table("fmt.station_status")
start = writer_a.current_snapshot().snapshot_id
print("both writers start from snapshot", start, writer_b.current_snapshot().snapshot_id)

# Two late rows (a station that was offline). Built from the table schema, so types match exactly.
late = lambda sid, bikes: pa.Table.from_pylist([{
    "polled_at": datetime(2026, 11, 17, 5, 0, tzinfo=timezone.utc),   # = 06:00 in Paris
    "station_id": sid, "station_code": "LATE", "bikes": bikes, "ebikes": 0, "docks_available": 10,
    "is_renting": True, "source_file": "manual-correction"}], schema=writer_a.schema().as_arrow())

writer_a.append(late(1, 5))
print("A committed snapshot", writer_a.current_snapshot().snapshot_id)
# B's view is now STALE: it still believes the current snapshot is `start`.
writer_b.append(late(2, 7))
print("B committed snapshot", writer_b.current_snapshot().snapshot_id,
      "-> the catalog refused B's first try (409: 'branch main has changed'), PyIceberg re-based the append and retried")

# %%
title("3.2 A REAL CONFLICT: B replaces rows that A has just changed")
writer_a = catalog().load_table("fmt.station_status")
writer_b = catalog().load_table("fmt.station_status")
writer_a.append(late(3, 1))                                     # A adds a row for station 3...
outcome = None
try:
    # ...while B, from its stale view, overwrites "all rows of station 3" (it never saw A's row)
    writer_b.overwrite(late(3, 2), overwrite_filter="station_id = 3")
    outcome = "committed"
except (CommitFailedException, ValidationException) as e:
    outcome = type(e).__name__
    print("B was stopped:", type(e).__name__, "-", str(e).splitlines()[0][:150])
# TODO 3.2: what happened to B? Set `b_outcome` to the value of `outcome` printed above
# ('committed', 'CommitFailedException' or 'ValidationException') and explain why in LAB.md.
b_outcome = None  # TODO 3.2
check("conflict_outcome", b_outcome)
# Clean up the 3 test rows (a delete by filter is also a commit)
catalog().load_table("fmt.station_status").delete("station_code = 'LATE'")
check("rows_after_conflict_demo", spark().sql("SELECT count(*) FROM fmt.station_status").first()[0])

# %%
title("3.3 SMALL FILES: Tuesday 06:30-12:00 arrives in 11 micro-batches of 30 minutes")
files = lambda: spark().sql("SELECT count(*) FROM fmt.station_status.files").first()[0]
print("data files before:", files())
for i in range(11):
    h, m = divmod(6 * 60 + 30 + 30 * i, 60)
    h2, m2 = divmod(6 * 60 + 30 + 30 * (i + 1), 60)
    stage("micro_batch", f"2026-11-17 {h:02d}:{m:02d}", f"2026-11-17 {h2:02d}:{m2:02d}")
    spark().sql("INSERT INTO fmt.station_status SELECT * FROM staging.micro_batch")
n_small = files()
check("data_files_after_micro_batches", n_small)
sql("""SELECT spec_id, count(*) AS files, round(avg(file_size_in_bytes)) AS avg_bytes, sum(record_count) AS rows
       FROM fmt.station_status.files GROUP BY spec_id ORDER BY spec_id""")
check("rows_after_micro_batches", spark().sql("SELECT count(*) FROM fmt.station_status").first()[0])

# %%
title("3.4 COMPACTION: rewrite the small files into bigger ones (a new snapshot, same rows)")
# TODO 3.4: call the procedure rewrite_data_files on fmt.station_status (catalog `lake`)
compaction_sql = None  # TODO 3.4: "CALL lake.system.rewrite_data_files(table => '...')"
sql(todo(compaction_sql, "3.4"))
check("data_files_after_compaction", files())
sql("SELECT operation, summary['added-data-files'] AS added_files, summary['deleted-data-files'] AS removed_files FROM fmt.station_status.snapshots ORDER BY committed_at DESC LIMIT 1")
print("Question 3.4: the old small files are no longer in the table. Are they still in the bucket? Why?")

# %%
title("3.5 EXPIRE SNAPSHOTS: forget old versions and delete the files only they used")
before = ls("lake/warehouse/fmt/station_status/data", show=False)
sql("SELECT count(*) AS snapshots FROM fmt.station_status.snapshots")
sql("CALL lake.system.expire_snapshots(table => 'fmt.station_status', older_than => current_timestamp(), retain_last => 1)")
after = ls("lake/warehouse/fmt/station_status/data", show=False)
print(f"objects under data/: {len(before)} -> {len(after)}")
check("snapshots_after_expire", spark().sql("SELECT count(*) FROM fmt.station_status.snapshots").first()[0])
print("Question 3.5: after this, can you still time travel to the accident of Part 2? Try it.")

# %%
title("3.6 ORPHAN FILES: objects in the table folder that NO snapshot references")
live = {r.file_path for r in spark().sql("SELECT file_path FROM fmt.station_status.files").collect()}
orphans = [p for p, _ in after if "s3://" + p not in live]
print("data objects not referenced by the table:", ["s3://" + p for p in orphans])
# Question 3.6 (LAB.md): who wrote this file? (hint: a writer that failed in 3.2 had already uploaded its Parquet file)
# The procedure remove_orphan_files deletes such files, but only those older than `older_than`
# (default: 3 days), so that it never deletes the file of a write that is still in progress.
# With a cut-off of "now" it refuses (safety rule of Iceberg): read the message.
try:
    sql("""CALL lake.system.remove_orphan_files(table => 'fmt.station_status',
                                                older_than => current_timestamp(), dry_run => true)""")
except Exception as e:  # noqa: BLE001
    print("remove_orphan_files refused:", str(e).splitlines()[0][:220])
check("orphan_data_files", len(orphans))
