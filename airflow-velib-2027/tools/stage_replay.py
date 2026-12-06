"""Plan B of the Airflow TP when the live Vélib' feed is down (or to get a full day of polls at once).

Copies the replay dataset of the PySpark lab (`../pyspark-lab/dataset/velib-lab-data.zip`: two days, 16-17/11/2026,
one station_status poll every 5 min + one station_information) into the raw layer of the TP, with the TP's names:
    raw/velib/StationStatus/<yyyymmdd>/station_status_<HHMMSS>[_retry].json
    raw/velib/StationInformation/<yyyymmdd>/station_information_000000.json (the dataset has no time for it)
The files are copied untouched (raw = what the source sent). Then students run Episode VII §2 (raw -> formatted) on
each file and Episode VIII §3 with combine_velib("20261116") / ("20261117"). Expected output: ../expected/combine_velib.out.txt.
Two files are truncated JSON on purpose (the formatter fails on them, as a broken API answer would).

Usage: python3 -I <path to>/tools/stage_replay.py [<lake root>] [<zip, default the PySpark lab one>]
Default lake root: ./datalake when the current folder has one (the Docker Compose project folder of
EPISODES-2027.md "Episode II-III on Airflow 3.4" §2, mounted as /home/airflow/datalake in the containers, work-59),
otherwise ~/datalake (a local, non-Docker Airflow). Run it from the project folder: the files appear in the containers.
Nothing is overwritten: an existing file is skipped. The IMDB branch has no replay: see README §8.
"""
import os
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
if len(sys.argv) > 1:
    LAKE = Path(sys.argv[1]).expanduser()
elif Path("datalake").is_dir():                      # the Compose project folder (lake mount)
    LAKE = Path("datalake").resolve()
else:
    LAKE = Path.home() / "datalake"
ZIP = Path(sys.argv[2]) if len(sys.argv) > 2 else HERE.parent.parent / "pyspark-lab/dataset/velib-lab-data.zip"
ENTITIES = {"station_status": "StationStatus", "station_information": "StationInformation"}

copied = skipped = 0
with zipfile.ZipFile(ZIP) as z:
    for name in sorted(z.namelist()):
        parts = name.split("/")              # raw/stationfeed/<feed>/<yyyymmdd>/<feed>_<yyyymmdd>T<HHMMSS>[_retry].json
        if len(parts) != 5 or parts[:2] != ["raw", "stationfeed"] or parts[2] not in ENTITIES or not name.endswith(".json"):
            continue
        feed, day, base = parts[2], parts[3], parts[4]
        stem = base[len(feed) + 1:]                            # <yyyymmdd>T<HHMMSS>[_retry].json, or "json" (no time)
        rest = stem.split("T", 1)[1] if "T" in stem else "000000.json"
        target = LAKE / "raw/velib" / ENTITIES[feed] / day / f"{feed}_{rest}"
        if target.exists():
            skipped += 1
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(z.read(name))
        copied += 1
print(f"{copied} files copied, {skipped} already there, into {LAKE}/raw/velib/")
for entity in ENTITIES.values():
    for d in sorted((LAKE / "raw/velib" / entity).glob("*")):
        print(f"  {entity}/{d.name}: {len(os.listdir(d))} files")
