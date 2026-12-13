"""Load the lab data into Elasticsearch with the bulk API (official Python client).

    python load_data.py stations   [--index velib-stations]     # 1 526 real stations (search, geo)
    python load_data.py station-ref [--index velib-station-ref] # 198 reference rows of the replay dataset (enrich)
    python load_data.py status     [--target velib-status] [--limit-files N] [--pipeline NAME]
    python load_data.py tickets    [--index velib-tickets] [--pipeline NAME]

Create the index / template / pipeline FIRST (Dev Tools, see LAB.md): this script only sends documents.
It REFUSES to load into an index that does not exist yet or that Elasticsearch created by itself (dynamic
mapping), and into velib-status before the 3.6 template exists: it says which step's PUT to run first.
(An early load would auto-create a plain index with guessed types, and your PUT would then fail with
resource_already_exists_exception.) Teachers: --no-guard skips the check.

`status` replays the 572 polls of the replay dataset (velib-lab-data.zip, the same data as the PySpark,
Kafka and Structured Streaming labs) in time order. Every station of every poll becomes one document,
sent *as the feed gives it* (+ `poll_ts` and `poll_file`): cleaning is the ingest pipeline's job.
Documents get a deterministic `_id` = "<station_id>-<poll_ts>" and op_type `create`, so a poll that is
sent twice is refused (HTTP 409) instead of being counted twice: idempotent loading.

Requires: pip install "elasticsearch>=9.5,<10"
"""
from __future__ import annotations

import argparse
import collections
import json
import os
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import labenv  # noqa: E402  (first: stops with a clear message on Python < 3.10)

try:
    from elasticsearch import helpers  # noqa: E402
except ImportError:
    sys.exit('The elasticsearch client is missing: activate the lab venv (source .venv/bin/activate), then '
             'pip install "elasticsearch>=9.5,<10" (SETUP.md step 2).')

LAB = HERE.parent
ZIP_CANDIDATES = [
    os.environ.get("LAB_ZIP", ""),
    str(LAB / "data" / "velib-lab-data.zip"),
    str(LAB.parent / "pyspark-lab" / "dataset" / "velib-lab-data.zip"),
]
STATIONS_FILE = LAB / "data" / "station_information_2026-11-23.json"
TICKETS_FILE = LAB / "data" / "tickets.json"


def find_zip() -> Path:
    for c in ZIP_CANDIDATES:
        if c and Path(c).exists():
            return Path(c)
    raise SystemExit("velib-lab-data.zip not found: put it in data/ or set LAB_ZIP=/path/to/velib-lab-data.zip")


def station_doc(s: dict) -> dict:
    return {
        "station_id": str(s["station_id"]),
        "station_code": s.get("stationCode"),
        "name": s["name"].strip(),
        "location": {"lat": s["lat"], "lon": s["lon"]},
        "capacity": s["capacity"],
        "rental_methods": s.get("rental_methods") or [],
    }


# index -> (lab step whose PUT creates it, a field the step maps as keyword: a dynamic mapping makes it text or long)
STEP_OF = {"velib-stations": ("1.3", "station_id"), "velib-station-ref": ("3.1", "station_id"),
           "velib-tickets": ("6.1", "ticket_id"), "velib-tickets-sem": ("A.3", "ticket_id")}


def refuse(msg: str) -> None:
    raise SystemExit("NOT LOADED: " + msg)


def guard_index(es, index: str) -> None:
    """Refuse to load into a missing index, or into one that a previous load auto-created (dynamic mapping)."""
    step, key = STEP_OF.get(index, ("your mapping", "station_id" if "station" in index else "ticket_id"))
    where = f"step {step} of LAB.md" if step[0].isdigit() else (
        f"step {step} of advanced/LAB-ADVANCED.md" if step[0] in "ABC" else step)
    if not es.indices.exists(index=index):
        refuse(f"the index {index} does not exist yet. PUT first, then load: run the PUT {index} request of "
               f"{where} in the Kibana Console, then run this command again.")
    mapping = es.indices.get_mapping(index=index)
    props = next(iter(mapping.body.values()))["mappings"].get("properties", {})
    if props and props.get(key, {}).get("type") != "keyword":
        refuse(f"{index} exists but {key} is mapped as {props.get(key, {}).get('type')!r}, not keyword: the index "
               f"was most likely auto-created by a load that ran before your PUT (dynamic mapping). Fix: "
               f"DELETE {index} in the Console, run the PUT {index} request of {where}, then load again.")


def guard_status(es, target: str) -> None:
    """velib-status must be created by the 3.6 template as a DATA STREAM with the cleaning pipeline."""
    try:
        t = es.indices.get_index_template(name=target).body["index_templates"][0]["index_template"]
    except Exception:  # 404: no template with that name
        t = None
    if t is None:
        refuse(f"no index template {target} yet. Do step 3.6 first (PUT _index_template/{target}), then load: "
               "without it Elasticsearch would create a plain index with guessed types and no pipeline.")
    settings = t.get("template", {}).get("settings", {}).get("index", {})
    pipeline = settings.get("default_pipeline")
    if "data_stream" not in t or not pipeline:
        refuse(f'the template {target} has no "data_stream": {{}} or no index.default_pipeline: fix it (step 3.6, '
               "PUT it again), then load.")
    try:
        es.ingest.get_pipeline(id=pipeline)
    except Exception:
        refuse(f"the template points to the pipeline {pipeline}, which does not exist: do step 3.3 first.")
    if es.indices.exists(index=target):
        try:
            streams = es.indices.get_data_stream(name=target).body.get("data_streams")
        except Exception:  # 404 on some versions when the name is a plain index
            streams = []
        if not streams:     # a plain index answers 200 with an EMPTY list
            refuse(f"{target} is a plain index, not a data stream: it was auto-created by a load that ran before "
                   f"the 3.6 template existed. Fix: DELETE {target} in the Console (the template stays), then load "
                   "again.")


def report(results) -> collections.Counter:
    c: collections.Counter = collections.Counter()
    first_errors = []
    for ok, item in results:
        op = next(iter(item.values()))
        status = op.get("status")
        err = op.get("error") or {}
        if status == 409 and err.get("type") != "version_conflict_engine_exception":
            status = "409-other"  # NOT a duplicate (e.g. the ML model is busy or restarting): show it
        c[status] += 1
        if not ok and status != 409 and len(first_errors) < 3:
            first_errors.append(err)
    for e in first_errors:
        print("  error:", json.dumps(e)[:400])
    return c


def bulk(es, actions):
    return report(helpers.streaming_bulk(es, actions, chunk_size=2000, raise_on_error=False,
                                         raise_on_exception=False))


def load_stations(es, a):
    if not a.no_guard:
        guard_index(es, a.index)
    data = json.loads(STATIONS_FILE.read_text(encoding="utf-8"))["data"]["stations"]
    acts = ({"_index": a.index, "_id": str(s["station_id"]), "_source": station_doc(s)} for s in data)
    c = bulk(es, acts)
    es.indices.refresh(index=a.index)
    print(f"stations: {len(data)} sent -> {dict(c)}; count in {a.index} = {es.count(index=a.index)['count']}")


def load_station_ref(es, a):
    if not a.no_guard:
        guard_index(es, a.index)
    with zipfile.ZipFile(find_zip()) as z:
        name = next(n for n in z.namelist() if n.endswith("station_information.json"))
        data = json.loads(z.read(name))["data"]["stations"]
    acts = ({"_index": a.index, "_id": str(s["station_id"]), "_source": station_doc(s)} for s in data)
    c = bulk(es, acts)
    es.indices.refresh(index=a.index)
    print(f"station-ref: {len(data)} sent -> {dict(c)}; count in {a.index} = {es.count(index=a.index)['count']}")


def load_status(es, a):
    if not a.no_guard:
        guard_status(es, a.target)
    corrupt, polls, docs_sent = [], 0, 0

    def actions():
        nonlocal polls, docs_sent
        with zipfile.ZipFile(find_zip()) as z:
            names = sorted(n for n in z.namelist() if "/station_status/" in n and n.endswith(".json"))
            if a.limit_files:
                names = names[: a.limit_files]
            for n in names:
                try:
                    poll = json.loads(z.read(n))
                except json.JSONDecodeError as e:  # truncated file: report it, keep going
                    corrupt.append(f"{Path(n).name} ({e.msg})")
                    continue
                polls += 1
                ts = poll["lastUpdatedOther"]
                for st in poll["data"]["stations"]:
                    doc = dict(st, poll_ts=ts, poll_file=Path(n).name)
                    docs_sent += 1
                    act = {"_op_type": "create", "_index": a.target, "_id": f"{st['station_id']}-{ts}", "_source": doc}
                    if a.pipeline:
                        act["pipeline"] = a.pipeline
                    yield act

    c = bulk(es, actions())
    es.indices.refresh(index=a.target)
    print(f"status: {polls} polls read, {docs_sent} documents sent")
    print(f"  created (201): {c.get(201, 0)}  duplicates refused (409): {c.get(409, 0)}  other: "
          f"{ {k: v for k, v in c.items() if k not in (201, 409)} }")
    print(f"  unreadable files skipped: {len(corrupt)} {corrupt}")
    print(f"  count in {a.target} = {es.count(index=a.target)['count']}")


def load_tickets(es, a):
    if not a.no_guard:
        guard_index(es, a.index)
    data = json.loads(TICKETS_FILE.read_text(encoding="utf-8"))["tickets"]

    def acts():
        for t in data:
            act = {"_index": a.index, "_id": t["ticket_id"], "_source": t}
            if a.pipeline:
                act["pipeline"] = a.pipeline
            yield act

    c = bulk(es, acts())
    es.indices.refresh(index=a.index)
    print(f"tickets: {len(data)} sent -> {dict(c)}; count in {a.index} = {es.count(index=a.index)['count']}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("stations"); s.add_argument("--index", default="velib-stations")
    s = sub.add_parser("station-ref"); s.add_argument("--index", default="velib-station-ref")
    s = sub.add_parser("status"); s.add_argument("--target", default="velib-status")
    s.add_argument("--limit-files", type=int, default=0); s.add_argument("--pipeline")
    s = sub.add_parser("tickets"); s.add_argument("--index", default="velib-tickets"); s.add_argument("--pipeline")
    for sp in sub.choices.values():
        sp.add_argument("--no-guard", action="store_true", help="teacher: skip the 'PUT first' checks")
    a = p.parse_args()
    es = labenv.es_client(request_timeout=300)
    {"stations": load_stations, "station-ref": load_station_ref, "status": load_status,
     "tickets": load_tickets}[a.cmd](es, a)


if __name__ == "__main__":
    sys.exit(main())
