"""Part 1 (worked example + 3 small TODOs, 20 min): create an Iceberg table and LOOK INSIDE it.

Run:  docker compose exec lab python part1_first_table.py      (re-runnable: it recreates the tables)
Engine: PyIceberg (the Python API of Iceberg) + DuckDB to read Avro/Parquet files.
"""
# %%
import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import BooleanType, IntegerType, LongType, NestedField, StringType, TimestamptzType

from common import INFO_SQL, cat_json, catalog, check, duck, feed, ls, read_avro, s3, start_part, title

start_part(1)   # checks the lake is at the start of Part 1 (else offers `python catchup.py 1`); progress line at the end

title("1.1 Declare the table: schema with field IDs + a hidden partition on the day of polled_at")
# Every column gets a permanent numeric ID. Iceberg tracks columns by ID, never by name or position:
# that is what makes rename / drop / add safe later (Part 2).
schema = Schema(
    NestedField(1, "polled_at", TimestamptzType(), required=True),
    NestedField(2, "station_id", LongType(), required=True),
    NestedField(3, "station_code", StringType()),
    NestedField(4, "bikes", IntegerType()),
    NestedField(5, "ebikes", IntegerType()),
    NestedField(6, "docks", IntegerType()),
    NestedField(7, "is_renting", BooleanType()),
)
# "Hidden" partitioning: the partition value is DERIVED from polled_at (transform day()).
# Readers filter on polled_at; they never need to know that a partition column exists.
spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=DayTransform(), name="polled_at_day"))

cat = catalog()
cat.create_namespace_if_not_exists("fmt")
for t in ("fmt.station_status", "fmt.station_info"):
    if cat.table_exists(t):
        cat.purge_table(t)           # re-runnable: drop the table and its files
    s3().delete_dir_contents("lake/warehouse/" + t.replace(".", "/"), missing_dir_ok=True)
table = cat.create_table("fmt.station_status", schema=schema, partition_spec=spec)
print("created", table.name(), "at", table.location())

# %%
title("1.2 First write: Monday 16/11 (Paris), already cleaned (dedup + 3 quality rules)")
day1 = feed("2026-11-16 00:00", "2026-11-17 00:00").drop_columns(["source_file"])
# The table is a contract: polled_at and station_id are `required`. PyIceberg refuses a DataFrame whose
# columns are nullable (try `table.append(day1)` to see the error), so we cast to the table's Arrow schema,
# which fails loudly if a null is really there.
day1 = day1.cast(table.schema().as_arrow())
table.append(day1)
check("day1_rows", day1.num_rows)

# The small reference table of the stations (used by the quality gate in Part 4)
info = duck().sql(INFO_SQL).to_arrow_table()
cat.create_table("fmt.station_info", schema=info.schema).append(info)
check("station_info_rows", info.num_rows)

# %%
title("1.3 LOOK INSIDE (1/4): the catalog only stores a POINTER to the current metadata file")
table = cat.load_table("fmt.station_status")
print("metadata pointer:", table.metadata_location)
ls("lake/warehouse/fmt/station_status")
# TODO 1.3: how many Parquet data files does the table have? Count the paths of `ls(...)` ending in .parquet
n_parquet = None  # TODO 1.3
check("day1_parquet_files", n_parquet)

# %%
title("1.4 LOOK INSIDE (2/4): the metadata file (JSON) = schema, partition spec, snapshots")
meta = cat_json(table.metadata_location)
print("keys:", list(meta))
print("format-version:", meta["format-version"], "| current-snapshot-id:", meta["current-snapshot-id"])
print("partition-specs:", meta["partition-specs"])
snap = meta["snapshots"][-1]
print("last snapshot summary:", snap["summary"])
# TODO 1.4: read the number of records of the table from the snapshot summary (it is a string!)
total_records = None  # TODO 1.4
check("snapshot_total_records", total_records)

# %%
title("1.5 LOOK INSIDE (3/4): snapshot -> manifest list (Avro) -> manifests (Avro)")
manifest_list = read_avro(snap["manifest-list"])
print(manifest_list[["manifest_path", "added_files_count", "added_rows_count", "partition_spec_id"]].to_string())
manifest = read_avro(manifest_list["manifest_path"][0])
for entry in manifest["data_file"]:
    print(f"{entry['record_count']:>7} rows  partition={entry['partition']}  {entry['file_path'].split('/data/')[1]}")

# %%
title("1.6 LOOK INSIDE (4/4): column statistics in the manifest = file skipping without opening files")
first = manifest["data_file"][0]
# Bounds are stored as Iceberg single-value binary: int = 4 bytes little-endian, long/timestamp = 8 bytes.
lo, hi = (int.from_bytes(first[k][4], "little", signed=True) for k in ("lower_bounds", "upper_bounds"))
print(f"file {first['file_path'].split('/')[-1]}: column 4 (bikes) between {lo} and {hi}")
# TODO 1.6: a query asks for `bikes > 80`. Using the upper bounds of column 4 of EVERY data file,
# how many files does the engine need to open? (0 means: answered from the metadata alone)
files_to_open = None  # TODO 1.6
check("files_to_open_bikes_gt_80", files_to_open)

# %%
title("1.7 The same table from another engine: DuckDB asks the same REST catalog")
con = duck()
con.execute("ATTACH 'lake' AS ice (TYPE iceberg, ENDPOINT 'http://catalog:8181', AUTHORIZATION_TYPE 'none')")
print(con.sql("""SELECT timezone('Europe/Paris', polled_at)::DATE AS paris_day, count(*) AS rows
                 FROM ice.fmt.station_status GROUP BY 1 ORDER BY 1"""))
print("Question 1.7: the table holds ONE Paris day but TWO partitions. Why? (see the partition values above)")
