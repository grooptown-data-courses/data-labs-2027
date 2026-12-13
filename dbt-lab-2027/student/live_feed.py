"""Live feed simulator for Part 4 of the dbt lab: the EL tool delivers the Velib' polls in 3 BATCHES.

Until now the landing was loaded once. In production the loader runs every few hours and appends what it
received. This script plays the loader: each call to `next` writes one more batch into velib_dbt/data/live/.

    python live_feed.py status                 what has been delivered so far
    python live_feed.py next                   deliver the next batch (1, 2, then 3), stamped "loaded now"
    python live_feed.py next --hours-ago 30    same, but pretend the load happened 30 hours ago (freshness demo)
    python live_feed.py reset --all            START PART 4 AGAIN in one command: asks [y/N], deletes data/live/
                                               AND velib.duckdb, rebuilds Parts 1-3 (dbt build with part4_live off),
                                               then prints the next command (live_feed.py next)
    python live_feed.py reset                  delete data/live/ only (the teacher's way; students use --all)

Typical use (from velib_dbt/): a Part 4 number is wrong, or an experiment of 4.1 b / 4.3 is over:
    python ../live_feed.py reset --all
    python ../live_feed.py next && dbt build --select live+ snap_stations     # batch 1, then the same for 2 and 3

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
import os
import shutil
import subprocess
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


def find_dbt() -> str | None:
    """The dbt of this venv first (next to the running python), then the one on PATH."""
    here = Path(sys.executable).parent
    for name in ("dbt", "dbt.exe"):
        if (here / name).exists():
            return str(here / name)
    return shutil.which("dbt")


def reset_all(project: Path, live: Path, yes: bool, target: str) -> None:
    """Delete the live batches AND the warehouse, then rebuild Parts 1-3: the student is back at the start of 4.0."""
    db = project / "velib.duckdb"
    print("This will DELETE:")
    print(f"  - {live}  (the delivered batches)")
    print(f"  - {db}  (your warehouse: every table of Parts 1-4)")
    print("then run `dbt build` to rebuild Parts 1-3 from your files (your .sql/.yml files are NOT touched).")
    if not yes:
        try:
            reply = input("Go on? [y/N] ").strip().lower()
        except EOFError:
            reply = ""
        if reply not in ("y", "yes"):
            sys.exit("Nothing deleted.")
    shutil.rmtree(live, ignore_errors=True)
    for f in (db, project / "velib.duckdb.wal"):
        try:
            f.unlink()
        except FileNotFoundError:
            pass
        except PermissionError:
            sys.exit(f"Could not delete {f}: another program has it open (DBeaver, DuckDB CLI, a Python shell). "
                     "Close it, then run this command again.")
    print(f"Deleted {live.name}/ and {db.name}.")
    dbt = find_dbt()
    cmd = [dbt or "dbt", "build", "--target", target, "--vars", "{part4_live: false}"]
    print("Rebuilding Parts 1-3 (≈ 10-20 s): " + " ".join(["dbt"] + cmd[1:]))
    if dbt is None:
        sys.exit("dbt not found: activate the venv (source .venv/bin/activate), then run the command above "
                 "from velib_dbt/.")
    env = dict(os.environ, DO_NOT_TRACK="1")
    rc = subprocess.run(cmd, cwd=project, env=env).returncode
    if rc != 0:
        print("\ndbt build reported an error or a failed test above (a Part 3 option you did not finish?). "
              "Parts 1-2 are rebuilt if their lines say OK/PASS.")
    print("\nBack at the start of Part 4 (4.0): no batch delivered, the live models and the snapshot are empty.\n"
          "Next, from velib_dbt/:\n"
          "  python ../live_feed.py next && dbt build --select live+ snap_stations     # batch 1 (then 2, then 3)")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", choices=["status", "next", "reset"])
    ap.add_argument("--hours-ago", type=float, default=0.0, help="pretend the delivery happened N hours ago")
    ap.add_argument("--force", action="store_true", help="deliver even if the load time goes backwards")
    ap.add_argument("--all", action="store_true",
                    help="with reset: also delete velib.duckdb and rebuild Parts 1-3 (asks first)")
    ap.add_argument("--yes", "-y", action="store_true", help="with reset --all: do not ask (scripts)")
    ap.add_argument("--target", default="duckdb", help="dbt target for reset --all (Part 4 runs on DuckDB only)")
    ap.add_argument("--project", default=str(HERE / "velib_dbt"), help="path of the dbt project (default: velib_dbt/)")
    args = ap.parse_args()

    project = Path(args.project).resolve()
    landing, live = project / "data" / "landing", project / "data" / "live"
    if not (landing / "station_status.parquet").exists():
        sys.exit(f"No landing data in {landing}: run this from the lab folder or give --project.")

    if args.action == "reset":
        if args.all:
            reset_all(project, live, args.yes, args.target)
            return
        shutil.rmtree(live, ignore_errors=True)
        print(f"Removed {live}. The tables built from it are still in velib.duckdb: to start Part 4 again in one "
              f"command, use  python ../live_feed.py reset --all  (deletes velib.duckdb too and rebuilds Parts 1-3).")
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
        sys.exit("All 3 batches are already delivered. `python ../live_feed.py reset --all` to start Part 4 again.")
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
                     f"Lower --hours-ago, or `reset --all` first (or --force for a demo).")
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
          f"Now run: dbt build --select live+ snap_stations")


if __name__ == "__main__":
    main()
