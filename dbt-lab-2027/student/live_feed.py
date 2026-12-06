"""Live feed simulator for Part 4 of the dbt lab: the EL tool delivers the Velib' polls in 3 BATCHES.

Until now the landing was loaded once. In production the loader runs every few hours and appends what it
received. This script plays the loader: each call to `next` writes one more batch into velib_dbt/data/live/.

    python live_feed.py status                 what has been delivered so far
    python live_feed.py next                   deliver the next batch (1, 2, then 3), stamped "loaded now"
    python live_feed.py next --hours-ago 30    same, but pretend the load happened 30 hours ago (freshness demo)
    python live_feed.py reset                  delete data/live/ (then delete velib.duckdb or use --full-refresh)

Load times must not go backwards: the incremental models filter on _loaded_at, so a batch stamped EARLIER than a
batch already delivered would be silently skipped. `next` refuses that case (use --hours-ago only on the first batch
after a reset, as in LAB.md 4.3; --force overrides the guard for a teacher demo).

What the batches contain (Paris time; same rows as data/landing/, only the delivery order changes):
    batch 1  all polls of Mon 16 Nov, EXCEPT the retry file of 23:40 (the loader will re-send it later)
    batch 2  Tue 17 Nov 00:00-11:59, EXCEPT 08:00-08:59 (a partition the loader missed)
             + the 16 Nov 23:40 retry file      -> a LATE DUPLICATE of polls already delivered
    batch 3  Tue 17 Nov 12:00-23:59
             + the missed 08:00-08:59 polls     -> LATE-ARRIVING data: older than polls already loaded
Station reference data (data/live/station_information.parquet, overwritten at each batch, for the snapshot):
    batch 2  station 6296 'Institut de France' grows from 34 to 38 docks; station 38060 is renamed
    batch 3  station 6296 goes back to 36 docks; station 38407 disappears from the feed (decommissioned)

Every row gets two loader columns: _batch_id and _loaded_at (UTC time of the delivery).
Only reads data/landing/*.parquet; standard library + duckdb.
"""
import argparse
import shutil
import sys
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
LATE_RETRY_FILE = "station_status_20261116T234000_retry.json"

PARIS = "(to_timestamp(feed_last_updated) at time zone 'Europe/Paris')"
BATCH_FILTERS = {
    1: f"cast({PARIS} as date) = date '2026-11-16' and _source_file <> '{LATE_RETRY_FILE}'",
    2: f"(cast({PARIS} as date) = date '2026-11-17' and extract(hour from {PARIS}) < 12"
       f" and extract(hour from {PARIS}) <> 8) or _source_file = '{LATE_RETRY_FILE}'",
    3: f"cast({PARIS} as date) = date '2026-11-17'"
       f" and (extract(hour from {PARIS}) >= 12 or extract(hour from {PARIS}) = 8)",
}
STATION_CHANGES = {
    1: "select * from info",
    2: """select * replace (
              case when station_id = 6296 then 38 else capacity end as capacity,
              case when station_id = 38060 then 'Gare Montparnasse - Arrivée (Pasteur side)' else name end as name)
          from info""",
    3: """select * replace (
              case when station_id = 6296 then 36 else capacity end as capacity,
              case when station_id = 38060 then 'Gare Montparnasse - Arrivée (Pasteur side)' else name end as name)
          from info where station_id <> 38407""",
}


def delivered(live: Path) -> list[int]:
    return sorted(int(p.stem.split("_")[1]) for p in (live / "station_status").glob("batch_*.parquet"))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", choices=["status", "next", "reset"])
    ap.add_argument("--hours-ago", type=float, default=0.0, help="pretend the delivery happened N hours ago")
    ap.add_argument("--force", action="store_true", help="deliver even if the load time goes backwards")
    ap.add_argument("--project", default=str(HERE / "velib_dbt"), help="path of the dbt project (default: velib_dbt/)")
    args = ap.parse_args()

    project = Path(args.project).resolve()
    landing, live = project / "data" / "landing", project / "data" / "live"
    if not (landing / "station_status.parquet").exists():
        sys.exit(f"No landing data in {landing}: run this from the lab folder or give --project.")

    if args.action == "reset":
        shutil.rmtree(live, ignore_errors=True)
        print(f"Removed {live}. Rebuild from scratch: dbt build --full-refresh (and delete velib.duckdb for the snapshot).")
        return

    done = delivered(live)
    if args.action == "status":
        print(f"Delivered batches: {done or 'none'} (3 in total)")
        if done:
            con = duckdb.connect()
            for row in con.execute(
                f"select _batch_id, count(*), min(_loaded_at), "
                f"min({PARIS}), max({PARIS}) "
                f"from read_parquet('{(live / 'station_status').as_posix()}/*.parquet') group by 1 order by 1"
            ).fetchall():
                print(f"  batch {row[0]}: {row[1]:>6} rows, loaded at {row[2]:%Y-%m-%d %H:%M} UTC, "
                      f"polls from {row[3]:%d/%m %H:%M} to {row[4]:%d/%m %H:%M} (Paris)")
        return

    batch = (done[-1] + 1) if done else 1
    if batch > 3:
        sys.exit("All 3 batches are already delivered. `python live_feed.py reset` to start again.")
    (live / "station_status").mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("set TimeZone = 'UTC'")
    loaded_at = f"(date_trunc('second', now()) - interval '{args.hours_ago * 3600:.0f} seconds')::timestamp"
    if done and not args.force:
        new_ts, last_ts = con.execute(
            f"select {loaded_at}, (select max(_loaded_at) from "
            f"read_parquet('{(live / 'station_status').as_posix()}/*.parquet'))").fetchone()
        if new_ts < last_ts:
            sys.exit(f"Refused: batch {batch} would be stamped {new_ts:%Y-%m-%d %H:%M} UTC, before batch {done[-1]} "
                     f"({last_ts:%Y-%m-%d %H:%M} UTC). The incremental models filter on _loaded_at and would skip it. "
                     f"Lower --hours-ago, or `reset` first (or --force for a demo).")
    out = (live / "station_status" / f"batch_{batch}.parquet").as_posix()
    con.execute(
        f"copy (select *, {batch} as _batch_id, {loaded_at} as _loaded_at "
        f"from read_parquet('{(landing / 'station_status.parquet').as_posix()}') "
        f"where {BATCH_FILTERS[batch]} order by feed_last_updated, station_id) to '{out}' (format parquet)"
    )
    con.execute(f"create view info as select * from read_parquet('{(landing / 'station_information.parquet').as_posix()}')")
    con.execute(
        f"copy (select *, {batch} as _batch_id, {loaded_at} as _loaded_at from ({STATION_CHANGES[batch]}) "
        f"order by station_id) to '{(live / 'station_information.parquet').as_posix()}' (format parquet)"
    )
    n = con.execute(f"select count(*) from '{out}'").fetchone()[0]
    print(f"Delivered batch {batch}: {n} station_status rows (+ station_information refreshed). "
          f"Now run: dbt build --select live   (and: dbt snapshot)")


if __name__ == "__main__":
    main()
