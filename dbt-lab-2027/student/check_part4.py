"""Checkpoints of Part 4 (live feed, incremental models, snapshot). Run after `dbt build` + `dbt snapshot`:
    python ../check_part4.py                 (or: python check_part4.py path/to/velib.duckdb)
It knows how many batches you delivered (python ../live_feed.py next) and checks the numbers of that stage.
"""
import os
import sys
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
DB = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "velib_dbt" / "velib.duckdb"

# distinct polls delivered / rows expected in live_polls (robust) and live_polls_naive after each batch
EXPECTED = {
    1: {"distinct_polls": 57400, "live_polls": 57400, "live_polls_naive": 57400, "snap_rows": 198, "snap_current": 198},
    2: {"distinct_polls": 80400, "live_polls": 80400, "live_polls_naive": 80400, "snap_rows": 200, "snap_current": 198},
    3: {"distinct_polls": 111600, "live_polls": 111600, "live_polls_naive": 109200, "snap_rows": 201, "snap_current": 197},
}
HINTS = {
    "live_polls": "the robust model must equal the distinct delivered polls: filter on loaded_at, merge on the key",
    "live_polls_naive": "the naive model misses the 2,400 late polls of 17/11 08:00-08:59 only after batch 3",
    "snap_rows": "run `dbt snapshot` (or dbt build) once after EACH batch: a skipped batch = a lost version",
    "snap_current": "current versions = dbt_valid_to is null; a decommissioned station is invalidated (hard_deletes)",
}


def main() -> None:
    if not DB.exists():
        sys.exit(f"No warehouse at {DB}: run dbt build first.")
    con = duckdb.connect(str(DB), read_only=True)
    os.chdir(DB.resolve().parent)          # the live views read data/live/... relative to the project folder
    tables = {r[0] for r in con.execute("select table_name from information_schema.tables").fetchall()}
    if "live_polls" not in tables:
        sys.exit("live_polls not built: set part4_live: true in dbt_project.yml, deliver a batch, run dbt build.")
    one = lambda sql: con.execute(sql).fetchone()[0]
    batch = one("select max(batch_id) from stg_live_station_status")
    exp = EXPECTED[batch]
    got = {
        "distinct_polls": one("select count(*) from (select distinct station_id, polled_at_epoch from stg_live_station_status)"),
        "live_polls": one("select count(*) from live_polls"),
        "live_polls_naive": one("select count(*) from live_polls_naive"),
    }
    if "snap_stations" in tables:
        got["snap_rows"] = one("select count(*) from snap_stations")
        got["snap_current"] = one("select count(*) from snap_stations where dbt_valid_to is null")
    print(f"Batches delivered and built: {batch} of 3")
    bad = checked = 0
    for key, value in exp.items():
        if key not in got:
            print(f"[ -- ] {key}: snap_stations not built yet (dbt snapshot)")
            continue
        ok = got[key] == value
        bad += not ok
        checked += 1
        print(f"[{'OK  ' if ok else 'FAIL'}] {key}: {got[key]}" + ("" if ok else f"   (expected {value})\n       hint: {HINTS.get(key, '')}"))
    if batch == 3 and "snap_stations" in tables:
        versions = con.execute("select capacity from snap_stations where station_id = 6296 order by dbt_valid_from").fetchall()
        ok = [v[0] for v in versions] == [34, 38, 36]
        bad += not ok
        checked += 1
        print(f"[{'OK  ' if ok else 'FAIL'}] history of station 6296 capacity: {[v[0] for v in versions]}" + ("" if ok else "   (expected [34, 38, 36])"))
    total = len(exp) + (1 if batch == 3 else 0)                # + the history of station 6296 after batch 3
    right = checked - bad
    print(f"Part 4 checkpoints, batch {batch}: {right} / {total} right · {bad} wrong, {total - checked} not built yet")
    pct = 100 * right // total if total else 100              # right checks only; floor, never 100% with one ✗
    if right == total:
        print(f"Part 4 checkpoints: {pct}% right · ✓ done" + (", deliver the next batch" if batch < 3 else ""))
    else:
        todo = ([f"fix the {bad} wrong checkpoint(s) above (hint printed under each)"] if bad else []) + \
               ([f"build the {total - checked} missing one(s) (dbt snapshot)"] if total > checked else [])
        print(f"Part 4 checkpoints: {pct}% right · ✗ not done yet: " + "; ".join(todo))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
