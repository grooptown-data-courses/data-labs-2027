"""Shared helpers for the lakehouse lab. You do not need to edit this file.

Three engines, one lake:
  * duck()     -> DuckDB connection that can read s3://lake/... (raw files, Parquet, Iceberg)
  * catalog()  -> PyIceberg client of the Iceberg REST catalog (Python API on tables + metadata)
  * spark()    -> Spark session whose catalog `lake` is the same REST catalog (Iceberg SQL)
plus small helpers to look at the object storage: s3(), ls(), cat_json().
"""
import json
import os
import sys
import time
from contextlib import contextmanager

# The lab scripts run INSIDE the lab container (Python 3.12). DuckDB and PyArrow need Python >= 3.11,
# PySpark 4.1 and PyIceberg >= 3.10: stop early with a clear message instead of an ImportError.
# Outside the container (e.g. `python part1_first_table.py` on the laptop with a recent Python but no lab
# packages), stop with the same hint instead of a raw ModuleNotFoundError.
_RUN_IN_CONTAINER = ("The lab scripts run inside the lab container, which has Python 3.12 and every package: on your laptop, in "
                     "the lab folder, run `docker compose exec lab bash`, then `python <script>.py` there (LAB.md, Setup).")
if sys.version_info < (3, 11):
    sys.exit(f"Python {sys.version_info.major}.{sys.version_info.minor} is too old for the lab scripts (Python 3.11 or "
             f"newer is needed). {_RUN_IN_CONTAINER}")


def _in_lab_container():
    """True inside the lab container: compose sets LH_S3_ENDPOINT there, and Docker creates /.dockerenv."""
    return "LH_S3_ENDPOINT" in os.environ or os.path.exists("/.dockerenv")


if not _in_lab_container():
    import importlib.util
    _missing = [m for m in ("pyarrow", "duckdb", "pyiceberg", "pyspark") if importlib.util.find_spec(m) is None]
    if _missing:
        sys.exit(f"This looks like your laptop, not the lab container: Python package(s) {', '.join(_missing)} "
                 f"missing. {_RUN_IN_CONTAINER}")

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
        mark, line = " ", f"  [ ] {name}: TODO not done yet"
    elif expected is None:
        mark, line = "?", f"  [?] {name} = {value} (no reference value)"
    elif value == expected:
        mark, line = "OK", f"  [OK] {name} = {value}"
    else:
        mark, line = "!!", f"  [!!] {name} = {value}, expected {expected}"
    print(line)
    _tally[mark] += 1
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


# --------------------------------------------------------------------------- start of a part: lake state + progress
# What the lake must look like at the START of Part N (= the state left by `python catchup.py N`). Read-only checks
# with PyIceberg (fast, no Spark). A part script that starts from another state would fail or give wrong counts
# half-way, so start_part() says so in one line and offers the catch-up first.
TAG = "published-2026-11-17"
_tally = {"OK": 0, "!!": 0, " ": 0, "?": 0}


def _status(name):
    """(PyIceberg table or None, one-line reason when it is missing)."""
    cat = catalog()
    if not cat.table_exists(name):
        return None, f"the table {name} does not exist"
    return cat.load_table(name), ""


def lake_problem(part):
    """None if the lake is in the state expected at the start of Part `part`, else a one-line description."""
    if part == 0:
        return None
    if part == 1:
        n = len(ls("lake/raw", show=False))
        return None if n == 573 else f"{n} raw files on the object store instead of 573 (Part 0 not done)"
    t, why = _status("fmt.station_status")
    if t is None:
        return why
    if part == 2 and not catalog().table_exists("fmt.station_info"):
        return "the table fmt.station_info does not exist"
    snap = t.current_snapshot()
    rows = int(snap.summary["total-records"]) if snap else 0
    cols = set(t.schema().column_names)
    refs = {name: ref.snapshot_ref_type.value for name, ref in t.metadata.refs.items()}
    want = {2: 56808, 3: 68884, 4: 81950, 5: 110452}[part]
    if rows != want:
        return f"fmt.station_status has {rows:,} rows, the start of Part {part} has {want:,}"
    if part == 2 and (len(t.metadata.snapshots) != 1 or "docks" not in cols or len(t.specs()) != 1):
        return "fmt.station_status was already changed by a run of Part 2"
    if part == 3 and ("docks_available" not in cols or len(t.specs()) != 2):
        return "fmt.station_status does not have the schema and partitioning of the end of Part 2"
    if part == 4 and set(refs) != {"main"}:
        return f"a run of Part 4 already left a branch or a tag ({', '.join(sorted(set(refs) - {'main'}))})"
    if part == 4 and len(t.metadata.snapshots) != 1:
        return "Part 3 is not finished (after compaction and snapshot expiry the table has 1 snapshot)"
    if part == 5 and TAG not in refs:
        return f"the tag {TAG} of Part 4 is missing"
    return None


def offer_catchup(part, problem):
    """Say what is wrong and offer `python catchup.py N` (y/n, default yes). Never runs it without asking:
    it empties the whole lake, including your own extra tables (e.g. Part 7)."""
    import subprocess
    import sys
    cmd = f"python catchup.py {part}"
    print(f"\n>>> The lake is not at the start of Part {part}: {problem}.")
    print(f"    `{cmd}` resets the lake and replays the reference up to the start of Part {part} (about 20 s).")
    print(f"    It deletes every table of the lab (yours too, including any Part 7 table) and rebuilds them.")
    answer = os.environ.get("LH_CATCHUP", "").strip().lower()      # yes / no: for scripts and tests
    if not answer:
        if not sys.stdin.isatty():
            print(f"    Not an interactive terminal: run `{cmd}`, then run this part again.")
            raise SystemExit(1)
        try:
            answer = input(f"    Run `{cmd}` now? [Y/n] ").strip().lower() or "y"
        except EOFError:
            answer = "n"
    if not answer.startswith("y"):
        print(f"    Nothing changed. Run `{cmd}` when you are ready, then run this part again.")
        raise SystemExit(1)
    here = os.path.dirname(os.path.abspath(__file__))
    rc = subprocess.run([sys.executable, os.path.join(here, "catchup.py"), str(part)], cwd=here).returncode
    if rc != 0:
        raise SystemExit(f"catchup.py {part} failed (exit {rc}): read the error above.")
    print(f">>> Caught up: Part {part} starts now.\n", flush=True)


def _todo_status(path):
    """{todo id: done?} read from the code of a part script: a TODO is open while its placeholder
    (`x = None  # TODO 1.3`, `pass  # TODO 2.5`, `"key": None,  # TODO 4.2`) is still there."""
    import re
    ids, still_open = [], set()
    for line in open(path, encoding="utf-8"):
        for tid in re.findall(r"TODO\s+(\d+\.\d+)", line):
            if tid not in ids:
                ids.append(tid)
        m = re.match(r"^([^#]*)#\s*TODO\s+(\d+\.\d+)", line)
        if m and re.search(r"(^\s*pass\s*$)|([=:]\s*None\s*,?\s*$)", m.group(1)):
            still_open.add(m.group(2))
    ids.sort(key=lambda s: tuple(int(x) for x in s.split(".")))
    return {tid: tid not in still_open for tid in ids}


# Number of check() lines of each part script when it runs to the end (reference run, expected/partN.out.txt).
# Checks a run did not reach (it stopped at a TODO) count as "not reached": not right.
CHECKS_PER_PART = {0: 1, 1: 5, 2: 8, 3: 7, 4: 8, 5: 2}


def verdict_line(label, right, total, problems, next_step):
    """Second progress line (lab rule, 2026-12-12): % of RIGHT checks only (wrong, empty, not reached = not right),
    then ✓ done only when everything is right, else ✗ with what to fix."""
    pct = int(100 * right / total) if total else 100        # floor: never shows 100% while one check is not right
    if right == total and not problems:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(problems)


def _plural(n, word):
    return f"{n} {word}" + ("" if n == 1 else "s")


def _progress_line(part, path, state):
    if state.get("skip"):
        return
    todos = _todo_status(path)
    done = [t for t, d in todos.items() if d]
    left = [t for t, d in todos.items() if not d]
    ok, bad, empty, unknown = _tally["OK"], _tally["!!"], _tally[" "], _tally["?"]
    ran = ok + bad + empty + unknown
    total = max(ran, CHECKS_PER_PART.get(part, ran))
    unreached = total - ran
    checks = f"checks: {ok} right, {bad} wrong, {empty} empty"   # no [..]: verify.sh greps them
    if unreached:
        checks += f", {unreached} not reached"
    print("\n" + "-" * 78)
    if todos:
        print(f"Part {part}: {len(done)} / {len(todos)} TODOs filled"
              + (f" · still open: {', '.join(left)}" if left else "") + f" · {checks}")
    else:
        print(f"Part {part}: worked example, no TODO · {checks}")
    problems = []
    if bad:
        problems.append(f"fix the {_plural(bad, 'wrong check')} above (expected value printed next to it)")
    if left:
        problems.append(f"fill TODO {', '.join(left)}")
    elif empty:
        problems.append(f"fill the {_plural(empty, 'empty check')} above")
    if unknown:
        problems.append(f"{_plural(unknown, 'check')} without a reference value: ask the teacher")
    if unreached and not left:
        problems.append(f"run the script to the end ({_plural(unreached, 'check')} not reached)")
    nxt = f"go to Part {part + 1}" if part < 5 else "Parts 6 and 7 are in LAB.md"
    print(verdict_line(f"Part {part}", ok, total, problems, nxt))
    if not problems and ok == total:
        print(f"Now answer the questions of Part {part} in LAB.md, "
              f"then compare with ANSWERS.md (open it only after you tried).")
    else:
        print(f"A wrong value says what was expected. Stuck? ANSWERS.md, Part {part}.")
    print("-" * 78)


def start_part(part):
    """Call first in every part script: checks the lake state (offers the catch-up) and prints the progress
    line of the part when the script ends (also when it stops at a TODO)."""
    import atexit
    import inspect
    path = os.path.abspath(inspect.stack()[1].filename)
    state = {"skip": True}                       # no progress line if we stop before the part starts
    atexit.register(_progress_line, part, path, state)
    try:
        problem = lake_problem(part)
    except Exception as e:  # noqa: BLE001 - catalog or object store not reachable
        print(f"\n>>> Cannot read the lake ({type(e).__name__}: {str(e).splitlines()[0][:120] if str(e) else ''}).")
        print("    Is the stack running? On your laptop, in the lab folder: `docker compose up -d`, "
              "then `python3 tools/check_env.py`.")
        raise SystemExit(1)
    if problem:
        offer_catchup(part, problem)
    state["skip"] = False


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
