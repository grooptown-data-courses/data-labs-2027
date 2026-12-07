#!/usr/bin/env python3
"""Catch up on an episode you could not finish, so that the next one works.

    python3 catchup.py 4    # before Episode 4: the replay days in datalake/raw/ (same as python3 stage_replay.py)
    python3 catchup.py 5    # before Episode 5: + formatted day 20261116 and an asset event for velib_usage

It never touches your DAG files and never deletes anything: it only ADDS files to ./datalake (existing files are
kept) and, for 5, posts one asset event through the REST API. It asks before doing anything.
Files written by catch-up are marked (`_CATCHUP`) and are not counted by check.py as your work.
Run it from this folder (the one with compose.yaml), with the stack running for 5.
"""
import subprocess
import sys
from pathlib import Path

if sys.version_info < (3, 9):
    sys.exit(f"Python 3.9 or newer is needed (you have {sys.version.split()[0]}).")

HERE = Path(__file__).resolve().parent
LAKE = HERE / "datalake"
DAY = "20261116"

# runs INSIDE the worker container, with the lab's own data code (dags/lib/velib.py)
FORMAT_IN_CONTAINER = r'''
import sys
sys.path.insert(0, "/opt/airflow/dags")
from pathlib import Path
import pandas as pd
from lib import velib
from lib.lake import raw_folder, formatted_folder
day = sys.argv[1]
frames, rejected = [], []
for f in sorted(raw_folder("StationStatus", day).glob("*.json")):
    try:
        frames.append(velib.status_to_frame(__import__("json").loads(f.read_text())))
    except ValueError:
        rejected.append(f.name)
out = formatted_folder("StationStatus", day)
out.mkdir(parents=True, exist_ok=True)
df = pd.concat(frames, ignore_index=True)
df.to_parquet(out / "_catchup.snappy.parquet", coerce_timestamps="us")
(out / "_CATCHUP").write_text("formatted by catchup.py 5, not by your DAG\n")
print(len(frames), "files", len(df), "rows", "rejected", rejected)
'''


def ask(question):
    if "--yes" in sys.argv:
        return True
    return input(question + " [Y/n] ").strip().lower() in ("", "y", "yes", "o", "oui")


def stage_raw():
    sys.path.insert(0, str(HERE))
    import stage_replay
    stage_replay.stage(LAKE)


def post_asset_event():
    sys.path.insert(0, str(HERE))
    import check   # same folder: reuses its REST API client and .env reading
    try:
        asset = check.API.asset("velib_status_formatted")
    except check.NotRunning:
        sys.exit("Airflow does not answer: docker compose up -d, then run catchup.py 5 again.")
    if not asset:
        sys.exit("Airflow does not know the asset velib_status_formatted yet: do TODO 5.a "
                 "(schedule=[STATUS_FORMATTED] in ep5_velib_usage.py), wait 10 s, then run catchup.py 5 again.")
    ev = check.API._call("POST", "/api/v2/assets/events",
                         {"asset_id": asset["id"], "extra": {"day": DAY, "catchup": True}})
    print(f"asset event posted for velib_status_formatted (day {DAY}, id {ev.get('id')}): "
          f"velib_usage starts if it is switched on.")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    if not args or args[0] not in ("4", "5"):
        print(__doc__)
        return 1
    n = args[0]
    if not (HERE / "compose.yaml").exists():
        sys.exit("Run catchup.py from the lab folder (the one with compose.yaml).")
    print(f"Catch-up for Episode {n}: adds the replay day {DAY} to datalake/raw/"
          + (" and a formatted copy + an asset event (your DAG files are not touched)" if n == "5" else ""))
    if not ask("Go on?"):
        return 1
    stage_raw()
    if n == "5":
        fmt = LAKE / "formatted/velib/StationStatus" / DAY
        own = [f for f in fmt.glob("*.parquet") if not f.name.startswith("_catchup")]
        if own:
            print(f"You already have {len(own)} formatted files for {DAY}: kept, no catch-up file needed.")
        else:
            p = subprocess.run(["docker", "compose", "exec", "-T", "airflow-worker", "python", "-c",
                                FORMAT_IN_CONTAINER, DAY], cwd=HERE, capture_output=True, text=True)
            if p.returncode != 0:
                sys.exit("formatting in the worker failed (run catchup.py from the folder where you ran "
                         "docker compose up, with the stack running):\n" + (p.stderr or p.stdout)[-1500:])
            print("formatted in the worker:", p.stdout.strip())
        post_asset_event()
    print("Done. python3 check.py shows your progress (catch-up files are marked ↺, not counted).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
