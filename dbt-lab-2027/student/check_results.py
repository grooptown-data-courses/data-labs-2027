"""Self-check of the dbt lab: compares what is in YOUR warehouse with the reference numbers.

Run it after `dbt build`, from the student folder:
    python check_results.py                     DuckDB target (or: python check_results.py path/to/velib.duckdb)
    python check_results.py --target bigquery   BigQuery target: reads YOUR dataset $DBT_STUDENT_DATASET in the
                                                project $GCP_PROJECT (default grooptown-dbt-tp), logged in with
                                                `gcloud auth application-default login` (no key file)
It only READS the warehouse. DuckDB: stop `dbt docs serve` or any DuckDB client first if it says the file is locked.
BigQuery: about 20 small queries (a few MB in total, each capped at 1 GB billed); the expected numbers are the same.
"""
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARGS = sys.argv[1:]
TARGET = "bigquery" if "bigquery" in ARGS else "duckdb"
PATHS = [a for a in ARGS if a not in ("--target", "bigquery", "duckdb")]
DB = Path(PATHS[0]) if PATHS else HERE / "velib_dbt" / "velib.duckdb"
PROJECT = os.environ.get("GCP_PROJECT", "grooptown-dbt-tp")
DATASET = os.environ.get("DBT_STUDENT_DATASET", "")
CP = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))
LANDING = HERE / "velib_dbt" / "data" / "landing" / "station_status.parquet"

results = {"ok": 0, "ko": 0, "todo": 0}


def report(step, label, got, expected, hint=""):
    ok = got == expected
    results["ok" if ok else "ko"] += 1
    mark = "OK  " if ok else "FAIL"
    line = f"[{mark}] {step:<4} {label}: {got}"
    if not ok:
        line += f"   (expected {expected})" + (f"\n             hint: {hint}" if hint else "")
    print(line)


def todo(step, label):
    results["todo"] += 1
    print(f"[ -- ] {step:<4} {label}: not built yet")


def connect_duckdb():
    """-> (rows(sql), name -> relation, set of relation names, landing relation or None)."""
    import duckdb
    if not DB.exists():
        sys.exit(f"No warehouse file at {DB}. Run `dbt build` in velib_dbt/ first (Part 1).")
    try:
        con = duckdb.connect(str(DB), read_only=True)
    except duckdb.IOException as e:
        sys.exit(f"Cannot open {DB} (is another program using it? stop `dbt docs serve`/DBeaver): {e}")
    # The staging VIEWS read 'data/landing/*.parquet', a path RELATIVE to the dbt project folder:
    # query them from that folder, or DuckDB finds no file (same thing in DBeaver or the duckdb CLI).
    os.chdir(DB.resolve().parent)
    rows = lambda sql: con.execute(sql).fetchall()
    tables = {r[0] for r in rows("select table_name from information_schema.tables")}
    landing = f"'{LANDING.resolve().as_posix()}'" if LANDING.exists() else None
    return rows, (lambda name: name), tables, landing


def connect_bigquery():
    """Same contract as connect_duckdb(), on YOUR BigQuery dataset (OAuth / ADC, never a key file)."""
    if not DATASET:
        sys.exit("Set your dataset first: export DBT_STUDENT_DATASET=dbt_<your name>  (the one dbt uses)")
    try:
        from google.cloud import bigquery          # installed with dbt-bigquery
    except ImportError:
        sys.exit("pip install dbt-bigquery==1.12.4 (it brings google-cloud-bigquery), venv activated")
    client = bigquery.Client(project=PROJECT, location="EU")
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=1_000_000_000)   # same safety net as profiles.yml
    rows = lambda sql: [tuple(r.values()) for r in client.query(sql, job_config=cfg).result()]
    tables = {r[0] for r in rows(f"select table_name from `{PROJECT}.{DATASET}.INFORMATION_SCHEMA.TABLES`")}
    return rows, (lambda name: f"`{PROJECT}.{DATASET}.{name}`"), tables, f"`{PROJECT}.velib_landing.station_status`"


def main():
    rows, T, tables, landing = connect_bigquery() if TARGET == "bigquery" else connect_duckdb()
    print(f"target {TARGET}: " + (f"{PROJECT}.{DATASET}" if TARGET == "bigquery" else str(DB)))
    one = lambda sql: rows(sql)[0][0]

    # Part 1 -----------------------------------------------------------------------------------------
    if landing:
        report("1", "landing rows", one(f"select count(*) from {landing}"), CP["1.landing_rows"])
    if "stg_station_status" in tables:
        report("1", "stg_station_status rows (duplicates removed)", one(f"select count(*) from {T('stg_station_status')}"),
               CP["1.stg_station_status_rows"], "114,000 landing rows - 2,400 duplicates")
        report("1", "first poll, Paris time", str(one(f"select min(polled_at) from {T('stg_station_status')}")),
               CP["1.first_poll_paris_time"], "the macro epoch_to_paris_time converts epoch seconds to Paris time")
    else:
        todo("1", "stg_station_status")
    if "stg_station_information" in tables:
        report("1", "stg_station_information rows", one(f"select count(*) from {T('stg_station_information')}"),
               CP["1.stg_station_information_rows"])

    # Part 2 -----------------------------------------------------------------------------------------
    if "int_station_status_checked" in tables:
        report("2.1", "int_station_status_checked rows", one(f"select count(*) from {T('int_station_status_checked')}"),
               CP["2.1.int_station_status_checked_rows"],
               "fewer rows than staging = an INNER join dropped the unknown stations: use a LEFT join")
        got = dict(rows(f"select reject_reason, count(*) from {T('int_station_status_checked')} "
                        "where reject_reason is not null group by 1 order by 1"))
        report("2.1", "reject reasons", got, CP["2.1.reject_reasons"],
               "rules are tested in order: unknown station first, then negative bikes OR docks, then bikes > capacity")
    else:
        todo("2.1", "int_station_status_checked")
    if "fct_station_status" in tables:
        report("2.2", "fct_station_status rows", one(f"select count(*) from {T('fct_station_status')}"),
               CP["2.2.fct_station_status_rows"], "keep the rows WHERE reject_reason IS NULL (not `= null`)")
        got = {str(d): {"polls": p, "rows": r} for d, p, r in rows(
            f"select poll_date, count(distinct polled_at), count(*) from {T('fct_station_status')} group by 1 order by 1")}
        report("2.2", "polls and rows per day", got, CP["2.2.fct_per_date"])
    else:
        todo("2.2", "fct_station_status")
    if "rejected_station_status" in tables:
        report("2.2", "rejected_station_status rows", one(f"select count(*) from {T('rejected_station_status')}"),
               CP["2.2.rejected_station_status_rows"])
    else:
        todo("2.2", "rejected_station_status")
    if "mart_station_hourly" in tables:
        report("2.4", "mart_station_hourly rows (station x day x hour)",
               one(f"select count(*) from {T('mart_station_hourly')}"), CP["2.4.mart_station_hourly_rows"])
        report("2.4", "polls of renting known stations", one(f"select sum(polls) from {T('mart_station_hourly')}"),
               CP["2.4.mart_station_hourly_polls"])
    else:
        todo("2.4", "mart_station_hourly")
    if "mart_network_rhythm" in tables:
        report("2.5", "mart_network_rhythm rows", one(f"select count(*) from {T('mart_network_rhythm')}"),
               CP["2.5.mart_network_rhythm_rows"], "one row per hour: group by poll_hour")
        shares = rows(f"select empty_share, full_share from {T('mart_network_rhythm')} order by poll_hour")
        close = lambda a, b: len(a) == len(b) and all(x is not None and abs(x - y) < 1e-4 for x, y in zip(a, b))
        report("2.5", "empty share by hour = Day 1", close([r[0] for r in shares], CP["2.5.empty_share_by_hour"]), True,
               "empty_share = round(avg(is_empty), 4)")
        report("2.5", "full share by hour = Day 1", close([r[1] for r in shares], CP["2.5.full_share_by_hour"]), True,
               "a station is full when it has no free dock: docks = 0")
        report("2.5", "every hour has a band (seed joined)",
               one(f"select count(*) from {T('mart_network_rhythm')} where band is null"), 0,
               "did you run `dbt seed` (or `dbt build`)?")
    else:
        todo("2.5", "mart_network_rhythm")

    # Part 3 (open task, option A) -------------------------------------------------------------------
    if "mart_station_empty_events" in tables:
        got = dict(rows(f"select event, count(*) from {T('mart_station_empty_events')} group by 1 order by 1"))
        report("3A", "empty-station events", got, CP["3A.empty_events"],
               "lag(bikes) over (partition by station_id order by polled_at_epoch), renting stations only")

    print(f"\n{results['ok']} OK, {results['ko']} to fix, {results['todo']} not built yet")
    return 1 if results["ko"] else 0


if __name__ == "__main__":
    sys.exit(main())
