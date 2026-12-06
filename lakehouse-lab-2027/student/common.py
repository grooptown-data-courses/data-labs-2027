"""Shared helpers for the lakehouse lab. You do not need to edit this file.

Three engines, one lake:
  * duck()     -> DuckDB connection that can read s3://lake/... (raw files, Parquet, Iceberg)
  * catalog()  -> PyIceberg client of the Iceberg REST catalog (Python API on tables + metadata)
  * spark()    -> Spark session whose catalog `lake` is the same REST catalog (Iceberg SQL)
plus small helpers to look at the object storage: s3(), ls(), cat_json().
"""
import json
import os
import time
from contextlib import contextmanager

S3_ENDPOINT = os.environ.get("LH_S3_ENDPOINT", "http://s3:8333")
CATALOG_URI = os.environ.get("LH_CATALOG_URI", "http://catalog:8181")
ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "lab-access-key")
SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "lab-secret-key-local-only")
REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKET = "lake"
WAREHOUSE = f"s3://{BUCKET}/warehouse"
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")   # unzipped dataset
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")     # local scratch

_host = S3_ENDPOINT.split("://", 1)[1]


# --------------------------------------------------------------------------- object storage
def s3():
    """pyarrow S3 filesystem on the lab object storage (paths are 'lake/raw/...', no s3://)."""
    from pyarrow import fs
    return fs.S3FileSystem(access_key=ACCESS_KEY, secret_key=SECRET_KEY, region=REGION,
                           endpoint_override=S3_ENDPOINT, scheme="http",
                           allow_bucket_creation=True)


def ls(prefix, show=True, limit=60):
    """List the objects under s3://<prefix> (recursively) with their sizes. Returns [(path, size)]."""
    from pyarrow import fs
    prefix = prefix.replace("s3://", "").rstrip("/")
    infos = s3().get_file_info(fs.FileSelector(prefix, recursive=True, allow_not_found=True))
    files = sorted((i.path, i.size) for i in infos if i.type == fs.FileType.File)
    if show:
        for p, size in files[:limit]:
            print(f"{size:>10,}  s3://{p}")
        if len(files) > limit:
            print(f"... {len(files) - limit} more")
        print(f"{len(files)} files, {sum(s for _, s in files):,} bytes under s3://{prefix}/")
    return files


def cat_json(path):
    """Read a JSON object (e.g. an Iceberg metadata file) from s3://..."""
    with s3().open_input_stream(path.replace("s3://", "")) as f:
        return json.loads(f.read())


def read_avro(path):
    """Read an Avro file (Iceberg manifest list / manifest) from s3://... -> list of dicts (via DuckDB)."""
    con = duck()
    con.execute("LOAD avro")
    return con.execute(f"SELECT * FROM read_avro('{path}')").fetch_df()


# --------------------------------------------------------------------------- engines
def duck():
    """DuckDB with the S3 secret of the lab, and the iceberg extension loaded."""
    import duckdb
    con = duckdb.connect()
    for ext in ("httpfs", "iceberg"):
        con.execute(f"LOAD {ext}")
    con.execute(f"""CREATE OR REPLACE SECRET lab_s3 (TYPE s3, KEY_ID '{ACCESS_KEY}', SECRET '{SECRET_KEY}',
                    REGION '{REGION}', ENDPOINT '{_host}', URL_STYLE 'path', USE_SSL false)""")
    return con


def catalog():
    """PyIceberg client of the REST catalog."""
    from pyiceberg.catalog import load_catalog
    return load_catalog("lake", **{
        "type": "rest", "uri": CATALOG_URI,
        "s3.endpoint": S3_ENDPOINT, "s3.access-key-id": ACCESS_KEY,
        "s3.secret-access-key": SECRET_KEY, "s3.region": REGION,
        "s3.path-style-access": "true",
    })


_spark = None


def spark():
    """Spark session (local, 2 cores) with the Iceberg catalog `lake` = the same REST catalog."""
    global _spark
    if _spark is not None:
        return _spark
    from pyspark.sql import SparkSession
    c = "spark.sql.catalog.lake"
    _spark = (SparkSession.builder.master("local[2]").appName("lakehouse-lab")
              .config("spark.jars", "/opt/jars/iceberg-spark-runtime.jar,/opt/jars/iceberg-aws-bundle.jar")
              .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
              .config(c, "org.apache.iceberg.spark.SparkCatalog")
              .config(f"{c}.type", "rest")
              .config(f"{c}.uri", CATALOG_URI)
              .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
              .config(f"{c}.s3.endpoint", S3_ENDPOINT)
              .config(f"{c}.s3.path-style-access", "true")
              .config(f"{c}.s3.access-key-id", ACCESS_KEY)
              .config(f"{c}.s3.secret-access-key", SECRET_KEY)
              .config(f"{c}.client.region", REGION)
              # PyIceberg writes the same tables from the same scripts: never trust a cached table version
              .config(f"{c}.cache-enabled", "false")
              .config("spark.sql.defaultCatalog", "lake")
              .config("spark.sql.session.timeZone", "Europe/Paris")
              .config("spark.driver.memory", "1g")
              .config("spark.sql.shuffle.partitions", "4")
              .config("spark.ui.showConsoleProgress", "false")
              .getOrCreate())
    _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def sql(query, n=20, show=True):
    """Run Spark SQL, print up to n rows, return the DataFrame."""
    df = spark().sql(query)
    if show:
        print(">>", " ".join(query.split())[:160])
        if df.columns:                       # DDL / DELETE return an empty result: nothing to print
            df.show(n, truncate=False)
    return df


# --------------------------------------------------------------------------- the Vélib' feed
# raw -> fmt in one DuckDB query (the same rules as the PySpark lab of Rodez Day 1):
# flatten the GBFS JSON, type it, drop the duplicate polls (*_retry.json files). The two truncated
# JSON files are skipped (ignore_errors needs the newline-delimited reader: one poll = one line).
FLAT_SQL = """
WITH raw AS (
  SELECT filename, lastUpdatedOther, data
  FROM read_json('s3://lake/raw/stationfeed/station_status/*/*.json',
                 filename = true, format = 'newline_delimited', ignore_errors = true)
), flat AS (
  SELECT to_timestamp(lastUpdatedOther)                                          AS polled_at,
         s.station_id::BIGINT                                                    AS station_id,
         s.stationCode                                                           AS station_code,
         s.num_bikes_available::INT                                              AS bikes,
         list_sum([coalesce(x.ebike, 0) for x in s.num_bikes_available_types])::INT AS ebikes,
         s.num_docks_available::INT                                              AS docks,
         s.is_renting = 1                                                        AS is_renting,
         filename                                                                AS source_file
  FROM raw, unnest(raw.data.stations) AS t(s)
)
SELECT * FROM flat
QUALIFY row_number() OVER (PARTITION BY station_id, polled_at ORDER BY source_file) = 1
"""

INFO_SQL = """
SELECT s.station_id::BIGINT AS station_id, s.stationCode AS station_code, s.name AS name,
       s.capacity::INT AS capacity, s.lat::DOUBLE AS lat, s.lon::DOUBLE AS lon
FROM read_json('s3://lake/raw/stationfeed/station_information/*/*.json') AS r,
     unnest(r.data.stations) AS t(s)
"""

# the three data-quality rules of the lab (a row breaking one of them must not reach `main`)
REJECT_REASON_SQL = """CASE WHEN i.capacity IS NULL THEN 'unknown_station'
     WHEN f.bikes < 0 OR f.docks < 0 THEN 'negative_value'
     WHEN f.bikes > i.capacity THEN 'over_capacity' END"""


def feed(start, end, validated=True, con=None):
    """Arrow table of the deduplicated polls with start <= polled_at < end (Paris local times,
    'YYYY-MM-DD HH:MM'). validated=True drops the rows that break a quality rule."""
    con = con or duck()
    con.execute("SET TimeZone = 'UTC'")          # Arrow timestamps leave DuckDB in UTC (Iceberg wants UTC)
    where = f"""f.polled_at >= timezone('Europe/Paris', TIMESTAMP '{start}:00')
                AND f.polled_at < timezone('Europe/Paris', TIMESTAMP '{end}:00')"""
    keep = f"AND ({REJECT_REASON_SQL}) IS NULL" if validated else ""
    return con.sql(f"""SELECT f.* FROM ({FLAT_SQL}) f LEFT JOIN ({INFO_SQL}) i USING (station_id)
                       WHERE {where} {keep} ORDER BY f.polled_at, f.station_id""").to_arrow_table()


def stage(name, start, end, validated=True):
    """Write a batch of the feed into the Iceberg table staging.<name> (replaced if it exists).
    Spark then copies it with INSERT INTO ... SELECT ... FROM staging.<name>. Returns the row count."""
    batch = feed(start, end, validated)
    cat = catalog()
    cat.create_namespace_if_not_exists("staging")
    ident = f"staging.{name}"
    if cat.table_exists(ident):
        cat.purge_table(ident)
    cat.create_table(ident, schema=batch.schema).append(batch)
    return batch.num_rows


# --------------------------------------------------------------------------- feedback
_CHECKS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "checkpoints.json")


def check(name, value):
    """Compare a value with the reference of the lab (checkpoints.json) and say if it matches."""
    try:
        expected = json.load(open(_CHECKS_FILE)).get(name)
    except FileNotFoundError:
        expected = None
    if value is None:
        print(f"  [ ] {name}: TODO not done yet")
    elif expected is None:
        print(f"  [?] {name} = {value} (no reference value)")
    elif value == expected:
        print(f"  [OK] {name} = {value}")
    else:
        print(f"  [!!] {name} = {value}, expected {expected}")
    return value


def todo(value, what):
    """Stop the script with a friendly message when a TODO is still empty."""
    if value is None:
        print(f"\n>>> TODO {what}: fill it in, then run the script again.")
        raise SystemExit(0)
    return value


def http_bytes(con):
    """Bytes downloaded by a DuckDB connection since the last call (needs CALL enable_logging('HTTP'))."""
    n = con.execute("""SELECT coalesce(sum(TRY_CAST(response.headers['Content-Length'] AS BIGINT)), 0)
                   FROM duckdb_logs_parsed('HTTP') WHERE request.type = 'GET'""").fetchone()[0]
    con.execute("CALL truncate_duckdb_logs()")
    return n


# --------------------------------------------------------------------------- misc
@contextmanager
def timer(label, results=None):
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    print(f"[{label}] {dt * 1000:,.0f} ms")
    if results is not None:
        results[label] = dt


def title(text):
    print("\n" + "=" * 78 + f"\n{text}\n" + "=" * 78)
