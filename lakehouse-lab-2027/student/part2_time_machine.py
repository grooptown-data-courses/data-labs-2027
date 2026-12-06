"""Part 2 (completion, 25 min): append, an overwrite accident, time travel, rollback, a correct
overwrite, schema evolution and partition evolution. Engine: Spark SQL on the same REST catalog.

Run:  docker compose exec lab python part2_time_machine.py
Not re-runnable as is (it changes the table): to start Part 2 again, run `python catchup.py 2` first.
Spark session time zone = Europe/Paris, so TIMESTAMP '2026-11-17 00:00:00' is Paris midnight.
"""
# %%
import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
from pyspark.sql import functions as F

from common import catalog, check, duck, spark, sql, stage, start_part, title, todo

start_part(2)   # checks the lake is at the start of Part 2 (else offers `python catchup.py 2`); progress line at the end

spark()    # starts Spark (10-20 s the first time)
count = lambda ref="fmt.station_status": spark().sql(f"SELECT count(*) FROM {ref}").first()[0]
snapshots = lambda: sql("""SELECT committed_at, snapshot_id, parent_id, operation,
                                  summary['added-records'] AS added, summary['deleted-records'] AS deleted,
                                  summary['total-records'] AS total
                           FROM fmt.station_status.snapshots ORDER BY committed_at""")

title("2.1 APPEND: Tuesday 00:00-06:00 arrives (staging table -> INSERT INTO)")
n = stage("batch_tue_night", "2026-11-17 00:00", "2026-11-17 06:00")
print("staged rows:", n)
sql("""INSERT INTO fmt.station_status
       SELECT polled_at, station_id, station_code, bikes, ebikes, docks, is_renting
       FROM staging.batch_tue_night""")
check("rows_after_append", count())
snapshots()

# %%
title("2.2 THE ACCIDENT: someone 're-runs Monday' with a static INSERT OVERWRITE")
before_accident = spark().sql("SELECT snapshot_id FROM fmt.station_status.snapshots ORDER BY committed_at DESC").first()[0]
print("current snapshot before the accident:", before_accident)
sql("""INSERT OVERWRITE fmt.station_status
       SELECT * FROM fmt.station_status
       WHERE polled_at >= TIMESTAMP '2026-11-16 00:00:00' AND polled_at < TIMESTAMP '2026-11-17 00:00:00'""")
check("rows_after_accident", count())
print("Without a PARTITION clause and in Spark's default 'static' mode, INSERT OVERWRITE replaces the WHOLE table.")
snapshots()

# %%
title("2.3 TIME TRAVEL: the old snapshot is still there (nothing was deleted from storage)")
# TODO 2.3: count the rows of the table AS IT WAS just before the accident (use `before_accident`)
rows_before = None  # TODO 2.3: spark().sql(f"SELECT count(*) FROM ... VERSION AS OF ...").first()[0]
check("rows_time_travel", rows_before)
# Time travel by timestamp works too (session time zone = Paris). We take "1 second after the first
# commit": the timestamp must not be earlier than the first snapshot, or Spark says it cannot find one.
# (Formatted by Spark, in the session time zone: a Python datetime would be in the container's zone, UTC.)
when = spark().sql("""SELECT date_format(min(committed_at) + INTERVAL 1 SECOND, 'yyyy-MM-dd HH:mm:ss')
                      FROM fmt.station_status.snapshots""").first()[0]
print(f"rows at {when}:", spark().sql(f"SELECT count(*) FROM fmt.station_status TIMESTAMP AS OF '{when}'").first()[0])

# %%
title("2.4 ROLLBACK: make the snapshot before the accident current again (a metadata-only operation)")
# TODO 2.4: call the Iceberg procedure rollback_to_snapshot of the catalog `lake`
rollback_sql = None  # TODO 2.4: "CALL lake.system.rollback_to_snapshot(...)"
sql(todo(rollback_sql, "2.4"))
check("rows_after_rollback", count())
sql("SELECT made_current_at, snapshot_id, is_current_ancestor FROM fmt.station_status.history ORDER BY made_current_at")

# %%
title("2.5 DO IT RIGHT: replace exactly Monday (Paris) with an overwrite BY FILTER")
monday = (F.col("polled_at") >= F.lit("2026-11-16 00:00:00").cast("timestamp")) & \
         (F.col("polled_at") < F.lit("2026-11-17 00:00:00").cast("timestamp"))
rerun = spark().table("fmt.station_status").where(monday).localCheckpoint()   # the "re-run" of Monday
current = lambda: spark().sql("SELECT snapshot_id FROM fmt.station_status.refs WHERE name = 'main'").first()[0]
snap_before_overwrite = current()
# TODO 2.5: write `rerun` back with DataFrameWriterV2: spark_df.writeTo(<table>).overwrite(<condition>)
pass  # TODO 2.5
# (the count is already 67,696 after the rollback: the check only counts once your overwrite made a new snapshot)
check("rows_after_overwrite_by_filter", count() if current() != snap_before_overwrite else None)
snapshots()
print("Question 2.5: why would `partitionOverwriteMode=dynamic` have been WRONG here? (hint: Question 1.7)")

# %%
title("2.6 SCHEMA EVOLUTION: add a column, rename a column - no data file is rewritten")
files_before = sorted(r.file_path for r in spark().sql("SELECT file_path FROM fmt.station_status.files").collect())
sql("ALTER TABLE fmt.station_status ADD COLUMN source_file STRING COMMENT 'raw file the row comes from'")
# TODO 2.6: rename the column docks to docks_available
rename_sql = None  # TODO 2.6
sql(todo(rename_sql, "2.6"))
files_after = sorted(r.file_path for r in spark().sql("SELECT file_path FROM fmt.station_status.files").collect())
check("data_files_rewritten_by_schema_change", len(set(files_before) ^ set(files_after)))
sql("SELECT station_id, docks_available, source_file FROM fmt.station_status LIMIT 3")
# Look inside an old Parquet file: the column is still called `docks` there. Iceberg maps it by field ID.
print(duck().sql(f"SELECT name, field_id FROM parquet_schema('{files_after[0]}') WHERE name <> 'schema'"))

# %%
title("2.7 PARTITION EVOLUTION: ~100 KB per day is far too small for daily partitions -> monthly from now on")
sql("ALTER TABLE fmt.station_status REPLACE PARTITION FIELD polled_at_day WITH months(polled_at) AS polled_at_month")
n = stage("batch_tue_0600", "2026-11-17 06:00", "2026-11-17 06:30")
sql("INSERT INTO fmt.station_status SELECT * FROM staging.batch_tue_0600")   # same column order as the table now
sql("SELECT spec_id, partition, record_count FROM fmt.station_status.files ORDER BY spec_id, record_count")
# TODO 2.7: how many partition specs does the table know now? (catalog().load_table(...).specs())
n_specs = None  # TODO 2.7
check("partition_specs", n_specs)
check("rows_end_of_part2", count())
print("Old files keep the day layout, new ones use months; a filter on polled_at prunes both (hidden partitioning).")
