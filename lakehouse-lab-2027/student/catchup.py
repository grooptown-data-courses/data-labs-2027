"""Catch up: reset the lake, then replay the reference operations so that you can start Part N.

Usage (inside the lab container, folder /lab/work):
    python catchup.py 0     empty lake (the same as reset.py)
    python catchup.py 1     raw files landed                       -> start Part 1
    python catchup.py 2     + fmt.station_status (Monday)           -> start Part 2
    python catchup.py 3     + Part 2 done (68,884 rows)             -> start Part 3
    python catchup.py 4     + Part 3 done (81,950 rows, compacted)  -> start Part 4
    python catchup.py 5     + Part 4 done (110,452 rows, tagged)    -> start Part 5 (or Part 7)
The replay takes the shortest path (no accident, no conflict demo): the history of snapshots is
shorter than yours would be, the rows and the table layout are the same.
"""
import sys

import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
import pyarrow.fs as pafs

from common import DATA_DIR, INFO_SQL, catalog, check, duck, s3, spark, stage


def reset():
    """Drop every table of the lab and empty the bucket."""
    cat = catalog()
    for ns in ("fmt", "staging", "bench", "agg"):
        try:
            tables = cat.list_tables(ns)
        except Exception:  # noqa: BLE001 - namespace does not exist
            continue
        for ident in tables:
            try:
                cat.drop_table(ident)          # the files are deleted below with the whole bucket
            except Exception as e:  # noqa: BLE001
                print("could not drop", ident, e)
    fs = s3()
    fs.create_dir("lake")
    fs.delete_dir_contents("lake", missing_dir_ok=True)
    print("lake emptied")


def part0():
    pafs.copy_files(f"{DATA_DIR}/raw", "lake/raw", destination_filesystem=s3())


def part1():
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import DayTransform
    from pyiceberg.types import BooleanType, IntegerType, LongType, NestedField, StringType, TimestamptzType
    from common import feed
    cat = catalog()
    cat.create_namespace_if_not_exists("fmt")
    schema = Schema(
        NestedField(1, "polled_at", TimestamptzType(), required=True),
        NestedField(2, "station_id", LongType(), required=True),
        NestedField(3, "station_code", StringType()), NestedField(4, "bikes", IntegerType()),
        NestedField(5, "ebikes", IntegerType()), NestedField(6, "docks", IntegerType()),
        NestedField(7, "is_renting", BooleanType()))
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=DayTransform(), name="polled_at_day"))
    table = cat.create_table("fmt.station_status", schema=schema, partition_spec=spec)
    table.append(feed("2026-11-16 00:00", "2026-11-17 00:00").drop_columns(["source_file"]).cast(table.schema().as_arrow()))
    info = duck().sql(INFO_SQL).to_arrow_table()
    cat.create_table("fmt.station_info", schema=info.schema).append(info)


def part2():
    stage("batch_tue_night", "2026-11-17 00:00", "2026-11-17 06:00")
    q = spark().sql
    q("""INSERT INTO fmt.station_status SELECT polled_at, station_id, station_code, bikes, ebikes, docks, is_renting
         FROM staging.batch_tue_night""")
    q("ALTER TABLE fmt.station_status ADD COLUMN source_file STRING COMMENT 'raw file the row comes from'")
    q("ALTER TABLE fmt.station_status RENAME COLUMN docks TO docks_available")
    q("ALTER TABLE fmt.station_status REPLACE PARTITION FIELD polled_at_day WITH months(polled_at) AS polled_at_month")
    stage("batch_tue_0600", "2026-11-17 06:00", "2026-11-17 06:30")
    q("INSERT INTO fmt.station_status SELECT * FROM staging.batch_tue_0600")


def part3():
    q = spark().sql
    for i in range(11):
        h, m = divmod(6 * 60 + 30 + 30 * i, 60)
        h2, m2 = divmod(6 * 60 + 30 + 30 * (i + 1), 60)
        stage("micro_batch", f"2026-11-17 {h:02d}:{m:02d}", f"2026-11-17 {h2:02d}:{m2:02d}")
        q("INSERT INTO fmt.station_status SELECT * FROM staging.micro_batch")
    q("CALL lake.system.rewrite_data_files(table => 'fmt.station_status')")
    q("CALL lake.system.expire_snapshots(table => 'fmt.station_status', older_than => current_timestamp(), retain_last => 1)")


def part4():
    stage("batch_tue_pm", "2026-11-17 12:00", "2026-11-18 00:00")      # validated: the gate would pass
    q = spark().sql
    q("ALTER TABLE fmt.station_status SET TBLPROPERTIES ('write.wap.enabled' = 'true')")
    q("INSERT INTO fmt.station_status SELECT * FROM staging.batch_tue_pm")
    q("ALTER TABLE fmt.station_status CREATE TAG `published-2026-11-17`")


STEPS = [part0, part1, part2, part3, part4]
EXPECTED_ROWS = {3: "rows_end_of_part2", 4: "rows_after_micro_batches", 5: "rows_after_publish"}

if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdigit() or not 0 <= int(sys.argv[1]) <= 5:
        raise SystemExit(__doc__)
    target = int(sys.argv[1])
    reset()
    for n, step in enumerate(STEPS[:target]):
        print(f"replaying part {n} ...", flush=True)
        step()
    if target in EXPECTED_ROWS:
        check(EXPECTED_ROWS[target], spark().sql("SELECT count(*) FROM fmt.station_status").first()[0])
    print(f"ready: you can start Part {target}")
