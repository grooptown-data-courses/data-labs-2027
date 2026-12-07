#!/usr/bin/env python3
"""Put the replay dataset (two days of Vélib' polls, 16-17/11/2026, one every 5 minutes) into datalake/raw/.

    python3 stage_replay.py

Copies velib-lab-data.zip (next to this file) into the raw layer with the lab's names:
    datalake/raw/velib/StationStatus/<yyyymmdd>/station_status_<HHMMSS>[_retry].json
    datalake/raw/velib/StationInformation/<yyyymmdd>/station_information_000000.json
Files are copied untouched (raw = what the source sent): two of them are truncated on purpose, as a broken API
answer would be. Nothing is overwritten or deleted: existing files are kept. Standard library only, Python 3.9+.
"""
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAKE = HERE / "datalake"
ENTITIES = {"station_status": "StationStatus", "station_information": "StationInformation"}
CANDIDATES = [HERE / "velib-lab-data.zip", HERE.parent.parent / "pyspark-lab/dataset/velib-lab-data.zip"]


def stage(lake: Path = LAKE) -> int:
    zip_path = next((z for z in CANDIDATES if z.exists()), None)
    if zip_path is None:
        sys.exit("velib-lab-data.zip not found next to stage_replay.py: get it again from the course repository.")
    copied = kept = 0
    with zipfile.ZipFile(zip_path) as z:
        for name in sorted(z.namelist()):
            parts = name.split("/")   # raw/stationfeed/<feed>/<yyyymmdd>/<feed>_<yyyymmdd>T<HHMMSS>[_retry].json
            if len(parts) != 5 or parts[:2] != ["raw", "stationfeed"] or parts[2] not in ENTITIES:
                continue
            feed, day, base = parts[2], parts[3], parts[4]
            stem = base[len(feed) + 1:]
            rest = stem.split("T", 1)[1] if "T" in stem else "000000.json"
            target = lake / "raw/velib" / ENTITIES[feed] / day / f"{feed}_{rest}"
            if target.exists():
                kept += 1
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(z.read(name))
            copied += 1
    print(f"{copied} files copied, {kept} already there, into {lake.name}/raw/velib/")
    for entity in ENTITIES.values():
        for d in sorted((lake / "raw/velib" / entity).glob("2*")):
            print(f"  {entity}/{d.name}: {len(list(d.glob('*.json')))} files")
    return copied


if __name__ == "__main__":
    if not (HERE / "compose.yaml").exists():
        sys.exit("Run it from the lab folder (the one with compose.yaml).")
    stage()
