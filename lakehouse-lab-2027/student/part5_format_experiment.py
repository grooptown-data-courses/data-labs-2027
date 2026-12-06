"""Part 5 (experiment, 15 min): the same 1.1 million rows stored as CSV, as Parquet and as an Iceberg
table on the object store. Measure the size, the scan time and the BYTES DOWNLOADED by two queries.
Engine: DuckDB (reads all three formats on S3) + PyIceberg (writes the Iceberg table).

Run:  docker compose exec lab python part5_format_experiment.py     (re-runnable, ~1-2 min)
First write your PREDICTIONS in LAB.md (table 5.0), then run, then explain the gaps.
"""
# %%
import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
import statistics
import time

from pyiceberg.transforms import DayTransform

from common import catalog, check, duck, http_bytes, ls, s3, start_part, title, todo

start_part(5)   # checks the lake is at the start of Part 5 (else offers `python catchup.py 5`); progress line at the end

COPIES = 10           # 10 shifted copies of the 2 days -> 20 days, ~1.1 M rows
RUNS = 3              # every query is run 3 times, we keep the median

title("5.1 Build the benchmark data: 10 copies of fmt.station_status, each shifted by 2 days")
con = duck()
con.execute("SET TimeZone = 'UTC'")
con.execute("ATTACH 'lake' AS ice (TYPE iceberg, ENDPOINT 'http://catalog:8181', AUTHORIZATION_TYPE 'none')")
con.execute(f"""CREATE TABLE bench AS
    SELECT polled_at + to_days(2 * k) AS polled_at, station_id, station_code, bikes, ebikes,
           docks_available, is_renting
    FROM ice.fmt.station_status, range({COPIES}) AS r(k)
    ORDER BY polled_at, station_id""")
n_rows = con.execute("SELECT count(*) FROM bench").fetchone()[0]
check("bench_rows", n_rows)

cat = catalog()                                   # re-runnable: forget the old Iceberg table, then the files
cat.create_namespace_if_not_exists("bench")
try:
    cat.drop_table("bench.station_status")
except Exception:  # noqa: BLE001 - first run: no table yet
    pass
s3().delete_dir_contents("lake/bench", missing_dir_ok=True)
con.execute("COPY bench TO 's3://lake/bench/csv/station_status.csv' (HEADER)")
con.execute("COPY bench TO 's3://lake/bench/parquet/station_status.parquet' (FORMAT parquet)")
arrow = con.sql("SELECT * FROM bench").to_arrow_table()
table = cat.create_table("bench.station_status", schema=arrow.schema, location="s3://lake/bench/iceberg")
with table.update_spec() as spec:                  # partitioned by day, like fmt.station_status in Part 1
    spec.add_field("polled_at", DayTransform(), "polled_at_day")
table.append(arrow)
meta = table.metadata_location

# %%
title("5.2 SIZE on the object store")
sizes = {}
for fmt in ("csv", "parquet", "iceberg"):
    objs = ls(f"lake/bench/{fmt}", show=False)
    sizes[fmt] = sum(s for _, s in objs)
    print(f"{fmt:8} {len(objs):4} objects  {sizes[fmt] / 1e6:8.1f} MB")
# TODO 5.2: how many times smaller than the CSV is the Parquet file? (round to 1 decimal)
csv_over_parquet = None  # TODO 5.2
print("CSV / Parquet size ratio:", todo(csv_over_parquet, "5.2"))

# %%
title("5.3 SCAN: two queries x three formats, time (median of 3) and bytes downloaded")
SOURCES = {
    "csv": "read_csv('s3://lake/bench/csv/station_status.csv')",
    "parquet": "read_parquet('s3://lake/bench/parquet/station_status.parquet')",
    "iceberg": f"iceberg_scan('{meta}')",
}
QUERIES = {
    # Q1: a full aggregate over 2 columns of every row
    "Q1 all rows, 2 columns": "SELECT station_id, avg(bikes) FROM {src} GROUP BY station_id",
    # Q2: a needle: one station on one day
    "Q2 one day, one station": """SELECT count(*), avg(bikes) FROM {src}
        WHERE polled_at >= TIMESTAMPTZ '2026-11-25 00:00:00+00' AND polled_at < TIMESTAMPTZ '2026-11-26 00:00:00+00'
          AND station_id = 38060""",
}
results = []
for qname, q in QUERIES.items():
    for fmt, src in SOURCES.items():
        times, downloaded = [], 0
        for _ in range(RUNS):
            c = duck()                                    # a fresh connection = no cache between runs
            c.execute("SET enable_external_file_cache = false")
            c.execute("CALL enable_logging('HTTP')")
            t0 = time.perf_counter()
            c.execute(q.format(src=src)).fetchall()
            times.append(time.perf_counter() - t0)
            downloaded = http_bytes(c)
        results.append((qname, fmt, statistics.median(times), downloaded))
print("\n{:26} {:8} {:>10} {:>14}".format("query", "format", "median ms", "MB downloaded"))
for qname, fmt, t, b in results:
    print(f"{qname:26} {fmt:8} {t * 1000:10,.0f} {b / 1e6:14.2f}")
check("q2_same_answer_all_formats", len({tuple(duck().execute(QUERIES['Q2 one day, one station'].format(src=s)).fetchone())
                                         for s in SOURCES.values()}) == 1)
print("""
Question 5.3: explain with the words 'column', 'row group statistics' and 'manifest' why
 - Q1 downloads much less from Parquet/Iceberg than from CSV,
 - Q2 downloads less from Iceberg than from the single Parquet file.
Question 5.4: on a cloud bill, which of the three columns of this table do you pay for?""")
