"""Part 0 (worked example, 10 min): land the raw files on object storage, query them in place.

Run:  docker compose exec lab python part0_land_raw.py
Nothing to fill in: read the code and the output, answer the questions at the bottom (in LAB.md).
"""
# %%
import common  # noqa: F401  (first import: stops early with a clear message on a too-old Python)
import os
import pyarrow.fs as pafs
from common import DATA_DIR, check, duck, ls, s3, start_part, title

start_part(0)   # prints the progress line of the part at the end

title("0.1 Create the bucket and land the raw files (= the raw / bronze layer)")
fs = s3()
fs.create_dir("lake")                       # a bucket is a top-level "directory" of the S3 API
src = os.path.join(DATA_DIR, "raw")
if not os.path.isdir(src):
    raise SystemExit(f"Dataset not found in {src}: on your laptop, from the lab folder: python3 -m zipfile -e dataset/velib-lab-data.zip student/data (LAB.md §Setup)")
pafs.copy_files(src, "lake/raw", destination_filesystem=fs)   # local disk -> S3 API, as an ingestion job would
files = ls("lake/raw", show=False)
print(f"{len(files)} objects, {sum(s for _, s in files):,} bytes")
check("raw_objects", len(files))
ls("lake/raw/stationfeed/station_status/20261116", limit=5)

# %%
title("0.2 Schema-on-read: SQL straight on the JSON files in the bucket (DuckDB)")
con = duck()
print(con.sql("""
    SELECT count(*) AS polls, min(to_timestamp(lastUpdatedOther)) AS first_poll,
           max(to_timestamp(lastUpdatedOther)) AS last_poll
    FROM read_json('s3://lake/raw/stationfeed/station_status/*/*.json',
                   format = 'newline_delimited', ignore_errors = true)"""))
# Without ignore_errors, one truncated file breaks the whole query (try it!):
try:
    con.sql("SELECT count(*) FROM read_json('s3://lake/raw/stationfeed/station_status/*/*.json')").fetchall()
except Exception as e:  # noqa: BLE001 - we want to show the error
    print("Without ignore_errors ->", type(e).__name__, str(e).splitlines()[0][:160])

# %%
title("0.3 What is a 'table' here? Only a naming convention: folders + files")
print(con.sql("""
    SELECT split_part(filename, '/', 7) AS day_folder, count(*) AS files
    FROM read_json('s3://lake/raw/stationfeed/station_status/*/*.json',
                   filename = true, format = 'newline_delimited', ignore_errors = true)
    GROUP BY 1 ORDER BY 1"""))
filer_port = os.environ.get("LH_FILER_PORT", "18988")   # set by compose.yaml from the host variable
print(f"Browse the bucket: http://localhost:{filer_port}/buckets/lake/raw/  (SeaweedFS file browser)")
