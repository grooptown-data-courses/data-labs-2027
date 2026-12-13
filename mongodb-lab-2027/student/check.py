"""Check YOUR MongoDB lab: what your statements left in the database, and the answers of student/my_answers.py.

    python3 student/check.py          all parts       (run it from the lab folder, the one with docker-compose.yml)
    python3 student/check.py 3        Part 3 only
    python3 student/check.py -v       also print what was found for each ✗

Read-only: it never writes to MongoDB nor to your files. Python 3.9+, standard library only.
For each step it prints ✓ (done and right) or ✗ (not done yet, or wrong) with a one-line hint,
then "Part N: x / y checks right · w wrong, e not done yet" and, on a new line, "Part N: z% right · ✓ done" or
"✗ not done yet: …" (z = right checks only), and the same two lines overall with a bar of right checks. ★ = optional, counted apart.
The expected answers are not printed: open student/ANSWERS.md after you tried.
Options: --project mongolab (Compose project name), same as `docker compose -p`.
"""
import argparse
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAB = HERE.parent
EXPECTED = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))
try:
    sys.stdout.reconfigure(errors="replace")      # old Windows consoles cannot print ✓ / ✗
except AttributeError:
    pass

TITLE = {0: "warm-up quiz", 1: "first look and CRUD", 2: "aggregation pipeline", 3: "indexes and explain",
         4: "schema design", 5: "transactions, replica set, change streams"}

# One JavaScript run collects everything the checks need (read-only: counts, index lists, collection options).
STATE_JS = r"""
const v = db.getSiblingDB('velib');
const colls = v.getCollectionInfos().reduce((m, c) => { m[c.name] = c; return m; }, {});
const has = c => c in colls;
const idx = c => has(c) && colls[c].type !== 'view' ? v.getCollection(c).getIndexes().map(i => ({ name: i.name,
  key: i.key, unique: !!i.unique, partial: i.partialFilterExpression || null,
  ttl: (i.expireAfterSeconds === undefined ? null : i.expireAfterSeconds) })) : [];
const s = {};
s.stations = v.stations.countDocuments();
s.status = v.status.countDocuments();
s.loc_points = v.stations.countDocuments({ 'location.type': 'Point' });
s.loc_lon_first = v.stations.countDocuments({ $expr: { $and: [
  { $eq: [{ $arrayElemAt: ['$location.coordinates', 0] }, '$lon'] },
  { $eq: [{ $arrayElemAt: ['$location.coordinates', 1] }, '$lat'] }] } });
if (has('reports')) {
  const mp = v.stations.findOne({ name: 'Gare Montparnasse - Arrivée' });
  s.reports = v.reports.find({}).toArray().map(r => ({ kind: r.kind, dock: r.dock === undefined ? null : r.dock,
    votes: r.votes, status: r.status || null, priority: r.priority || null,
    comments: Array.isArray(r.comments) ? r.comments.length : null,
    at_mp: mp ? String(r.station_id) === String(mp._id) : false, station: String(r.station_id) }));
}
s.station_daily = has('station_daily') ? v.station_daily.countDocuments() : null;
s.idx_status = idx('status');
s.idx_stations = idx('stations');
s.idx_alerts = idx('alerts');
if (has('status_hourly')) {
  s.hourly = v.status_hourly.countDocuments();
  const b = v.status_hourly.findOne({ '_id.station_id': Long('1055541632'), '_id.hour': ISODate('2026-11-17T07:00:00Z') });
  s.hourly_bucket = b ? { n: b.n, min: b.min_bikes, max: b.max_bikes, sum: b.sum_bikes,
                          measures: Array.isArray(b.measures) ? b.measures.length : null } : null;
}
if (has('status_ts')) { s.ts_type = colls.status_ts.type; s.ts_count = v.status_ts.countDocuments(); }
if (has('status_checked')) {
  const js = ((colls.status_checked.options || {}).validator || {}).$jsonSchema || null;
  s.checked = js ? { required: js.required || [], props: js.properties || {} } : { required: [], props: {} };
  s.checked_has_validator = !!js;
}
if (has('live')) {
  s.live = v.live.countDocuments();
  const a = v.live.findOne({ _id: Long('1055541632') });
  s.live_a = a ? { bikes: a.bikes, docks: a.docks } : null;
}
if (has('trips')) {
  const empty = v.status.distinct('station_id', { polled_at: ISODate('2026-11-17T07:00:20Z'), num_bikes_available: 0 });
  s.trips_from_a = v.trips.countDocuments({ from: Long('1055541632') });
  s.trips_from_empty = v.trips.countDocuments({ from: { $in: empty } });
  s.trips_dave = v.trips.countDocuments({ user: 'dave' });
}
if (has('events')) {
  s.events = v.events.find({}).toArray().map(e => ({ id: e._id, kind: e.kind }));
}
print('@@STATE@@' + EJSON.stringify(s, { relaxed: true }));
"""


def read_state(project):
    cmd = ["docker", "compose", "-p", project, "exec", "-T", "mongo1", "mongosh", "--quiet", "velib", "--eval", STATE_JS]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=120, cwd=LAB)
    except FileNotFoundError:
        return None, "Docker is not installed or not on PATH: follow the Set-up section of LAB.md"
    except subprocess.TimeoutExpired:
        return None, "MongoDB did not answer within 2 minutes: `docker compose ps`, then try again"
    for line in p.stdout.splitlines():
        if line.startswith("@@STATE@@"):
            return json.loads(line[len("@@STATE@@"):]), None
    return None, ("the lab is not started yet (or not in this folder): follow the Set-up section of LAB.md "
                  "(`docker compose up -d`, then `python3 tools/check_env.py`)")


def load_answers():
    path = HERE / "my_answers.py"
    if not path.exists():
        return {}, "student/my_answers.py is missing (it comes with the lab)"
    try:
        # compiled from the source every run: no __pycache__, so an edit made in the same second
        # with the same file size is never hidden by stale bytecode (#1014)
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {})), None
    except Exception as exc:                          # a typo must not hide the other checks
        return {}, f"student/my_answers.py cannot be read ({type(exc).__name__}: {exc}): fix the line it names"


# ------------------------------------------------------------------------------------------- state checks
def _idx(s, coll, name=None, key=None):
    for i in s.get("idx_" + coll) or []:
        if (name is None or i["name"] == name) and (key is None or i["key"] == key):
            return i
    return None


def c_location(s):
    if s["loc_points"] == 0:
        return False, "no `location` yet: run the updateMany of 1.6 (update WITH a pipeline: note the [ ])"
    if s["loc_lon_first"] != EXPECTED["stations"]:
        return False, f"{s['loc_lon_first']} / {EXPECTED['stations']} stations have coordinates [lon, lat] in that order"
    return True, ""


def _reports(s):
    return s.get("reports")


def c_reports_insert(s):
    r = _reports(s)
    if r is None:
        return False, "no `reports` collection yet: 1.5 insertOne / insertMany"
    docks = sorted((x["dock"] for x in r if x["kind"] == "broken_dock" and x["dock"] is not None))
    if not ({12, 3} <= set(docks)):
        return False, f"broken_dock reports for docks {docks}: expected dock 12 (Gare Montparnasse - Arrivée) and dock 3"
    return True, ""


def c_reports_update(s):
    r = _reports(s) or []
    d12 = [x for x in r if x["kind"] == "broken_dock" and x["dock"] == 12]
    if not d12:
        return False, "the dock-12 report is missing (insertOne of 1.5)"
    x = d12[0]
    if x["votes"] != 2 or x["comments"] != 1 or x["status"] != "confirmed":
        return False, (f"dock 12 has votes={x['votes']}, comments={x['comments']}, status={x['status']}: one updateOne "
                       "with $inc, $push and $set together")
    return True, ""


def c_reports_upsert(s):
    r = _reports(s) or []
    d7 = [x for x in r if x["kind"] == "broken_dock" and x["dock"] == 7]
    if len(d7) != 1:
        return False, f"{len(d7)} report(s) for dock 7: updateOne(filter on station + kind + dock, ..., {{upsert: true}})"
    if not d7[0]["at_mp"] or not d7[0]["votes"]:
        return False, "the dock-7 report must be at Gare Montparnasse - Arrivée with votes set ($inc or $setOnInsert)"
    return True, ""


def c_reports_many(s):
    r = _reports(s) or []
    broken = [x for x in r if x["kind"] == "broken_dock"]
    if not broken or any(x["priority"] != "high" for x in broken):
        return False, "every broken_dock report needs priority: 'high' (updateMany, run it AFTER the upsert)"
    if any(x["kind"] == "dirty_bike" for x in r):
        return False, "a dirty_bike report is still there: deleteMany({kind: 'dirty_bike'})"
    return True, ""


def c_station_daily(s):
    n = s.get("station_daily")
    if n is None:
        return False, "no `station_daily` collection yet (2.7, open task)"
    return n == EXPECTED["station_daily"], f"{n} documents: one per station and Paris day, orphans removed; $merge on _id"


def c_temp_indexes_dropped(s):
    left = [n for n in ("bikes", "time", "bikes_time") if _idx(s, "status", name=n)]
    if left:
        return False, f"still there: {left}: drop them at the end of 3.2 (db.status.dropIndex('bikes'), ...)"
    if not _idx(s, "status", name="empty_only") and not _idx(s, "status", name="one_obs_per_poll"):
        return False, "not done yet: create, compare and then drop the three indexes of 3.2"
    return True, ""


def c_partial(s):
    i = _idx(s, "status", name="empty_only")
    if not i:
        return False, "no index named empty_only on status (3.3)"
    if i["key"] != {"polled_at": 1}:
        return False, f"empty_only is on {i['key']}: the lab indexes polled_at only"
    p = i["partial"] or {}
    v = p.get("num_bikes_available")
    if not (v == 0 or v == {"$eq": 0}):
        return False, f"partialFilterExpression is {p}: keep only the documents with 0 bikes"
    return True, ""


def c_dedup(s):
    if s["status"] == EXPECTED["status_loaded"]:
        return False, "status still holds the duplicates: 3.4 deleteMany of the extra _ids"
    return s["status"] == EXPECTED["status_dedup"], f"status has {s['status']} documents after your deleteMany"


def c_unique(s):
    i = _idx(s, "status", key={"station_id": 1, "polled_at": 1})
    if not i or not i["unique"]:
        return False, "no UNIQUE index on {station_id: 1, polled_at: 1} yet (3.4, after the deleteMany)"
    if _idx(s, "status", name="station_id_1_polled_at_1") and not _idx(s, "status", name="station_id_1_polled_at_1")["unique"]:
        return False, "drop the old non-unique station_id_1_polled_at_1 (redundant with the unique one)"
    return True, ""


def c_ttl(s):
    i = _idx(s, "alerts", key={"created_at": 1})
    if not i:
        return False, "no index on alerts.created_at yet (3.5)"
    return i["ttl"] == 30, f"expireAfterSeconds is {i['ttl']}"


def c_geo(s):
    return bool(_idx(s, "stations", key={"location": "2dsphere"})), "createIndex({location: '2dsphere'}) on stations (3.6)"


def c_hourly(s):
    n = s.get("hourly")
    if n is None:
        return False, "no `status_hourly` collection yet: the $out of 4.2"
    if n != EXPECTED["hourly"]:
        return False, f"{n} buckets: one per station and HOUR ($dateTrunc unit 'hour')"
    b = s.get("hourly_bucket")
    if not b or b != EXPECTED["hourly_bucket"]:
        return False, f"bucket station 1055541632 at 07:00Z = {b}: min_bikes = $min, max_bikes = $max, $push the measures"
    return True, ""


def c_ts(s):
    if s.get("ts_type") is None:
        return False, "no `status_ts` collection yet (4.3)"
    if s["ts_type"] != "timeseries":
        return False, f"status_ts is a '{s['ts_type']}' collection: create it with the timeseries option"
    return s["ts_count"] == EXPECTED["status_dedup"], f"{s['ts_count']} measurements (run 4.3 after the dedup of 3.4)"


def c_validator(s):
    if "checked" not in s:
        return False, "no `status_checked` collection yet (4.5)"
    if not s.get("checked_has_validator"):
        return False, "status_checked has no $jsonSchema validator: createCollection('status_checked', {validator: ...})"
    need = {"station_id", "polled_at", "num_bikes_available", "num_docks_available"}
    req = set(s["checked"]["required"])
    if not need <= req:
        return False, f"required = {sorted(req)}: the four fields must be required"
    pr = s["checked"]["props"]
    types = {k: (pr.get(k) or {}).get("bsonType") for k in need}
    if types != {"station_id": "long", "polled_at": "date", "num_bikes_available": "int", "num_docks_available": "int"}:
        return False, f"bsonType per field = {types}"
    if any((pr.get(k) or {}).get("minimum") != 0 for k in ("num_bikes_available", "num_docks_available")):
        return False, "bikes and docks need minimum: 0"
    return True, ""


def c_live(s):
    if s.get("live") is None:
        return False, "no `live` collection yet: the $out of 5.1"
    return s["live"] == EXPECTED["live"], f"live has {s['live']} stations (the $match on the 07:00:20Z poll)"


def c_tx(s):
    if s.get("trips_from_a") is None:
        return False, "no `trips` collection yet (5.1)"
    if s["trips_from_a"] < 1:
        return False, "no trip from station 1055541632: rent there (the $inc of the updateOne: bikes -1, docks +1)"
    if s["trips_from_empty"]:
        return False, (f"{s['trips_from_empty']} trip(s) from an empty station: the abort did not roll back. "
                       "Write through session.getDatabase(...) and throw inside withTransaction")
    a = s.get("live_a")
    if not a or a["bikes"] + a["docks"] != EXPECTED["live_a_total"]:
        return False, f"station 1055541632 in live = {a}: bikes and docks must move together ($inc both)"
    return True, ""


def c_wc(s):
    if not s.get("trips_dave"):
        return False, "not done yet: the two runCommand inserts of 5.2"
    return True, ""


def c_events(s):
    ev = s.get("events")
    if ev is None:
        return False, "no `events` collection yet (5.4)"
    got = sorted((e["id"], e["kind"]) for e in ev)
    return got == [(1, "refilled")], f"events holds {got}: insert 1 and 2, update 1 to 'refilled', delete 2"


# (part, id, label, kind, key, optional, hint)  kind: "state" (function) | "answer" (my_answers.py id)
CHECKS = [
    (0, "W1", "CP during a partition", "answer", "W1", False, "deck S8: CAP slides (CP may become unavailable)"),
    (0, "W2", "denormalisation PEOPLE + CAR", "answer", "W2", False, "deck S8: Denormalization slides"),
    (0, "W3", "N=3, W=2, R=1", "answer", "W3", False, "quorum rule R + W > N"),
    (1, "Q1.1a", "why station_id is a Long", "answer", "Q1.1a", False, "look at the largest station_id"),
    (1, "Q1.1b", "polled_at vs file name", "answer", "Q1.1b", False, "BSON dates are stored in UTC; Paris is UTC+1 in November"),
    (1, "Q1.1c", "why reshape bike_types", "answer", "Q1.1c", False, "write 'at least 5 e-bikes' in both shapes"),
    (1, "Q1.3", "BSON is typed: 3 results", "answer", "Q1.3", False, "run the three countDocuments of 1.3"),
    (1, "Q1.4", "dotted-path count (b)", "answer", "Q1.4", False, "run query (b) of 1.4"),
    (1, "Q1.4b", "what (b) matches wrongly", "answer", "Q1.4b", False, "find a document counted by (b) and not by (a)"),
    (1, "Step 1.5a", "reports inserted", "state", c_reports_insert, False, ""),
    (1, "Step 1.5b", "vote + comment + status in one updateOne", "state", c_reports_update, False, ""),
    (1, "Step 1.5c", "upsert of dock 7", "state", c_reports_upsert, False, ""),
    (1, "Step 1.5d", "updateMany priority + deleteMany", "state", c_reports_many, False, ""),
    (1, "Step 1.6", "GeoJSON location on every station", "state", c_location, False, ""),
    (1, "Q1.6", "why longitude first", "answer", "Q1.6", False, "GeoJSON = [x, y]"),
    (2, "Q2.1", "without timezone", "answer", "Q2.1", False, "remove the option and compare the first line"),
    (2, "Q2.2", "where the duplicates come from", "answer", "Q2.2", False, "read example_files"),
    (2, "Q2.3a", "group before $lookup", "answer", "Q2.3a", False, "count the documents entering the $lookup"),
    (2, "Q2.3b", "$unwind option for orphans", "answer", "Q2.3b", False, "manual: $unwind, option preserve..."),
    (2, "Q2.6", "the first $group of 2.6", "answer", "Q2.6", False, "what does a retry duplicate do to $shift?"),
    (2, "Q2.5 ★", "$bucketAuto", "answer", "Q2.5", True, "compare the 4 bucket sizes"),
    (2, "Step 2.7 ★", "station_daily", "state", c_station_daily, True, ""),
    (2, "Q2.7 ★", "0% stations", "answer", "Q2.7", True, "look at is_renting of those stations on that day"),
    (3, "Step 3.2", "temporary indexes compared and dropped", "state", c_temp_indexes_dropped, False, ""),
    (3, "Q3.2", "planner choice without hint", "answer", "Q3.2", False, "stats(db.status.find(...).sort(...)) without .hint"),
    (3, "Q3.2b", "ESR rule", "answer", "Q3.2b", False, "compare the three rows of your table"),
    (3, "Step 3.3", "partial index empty_only", "state", c_partial, False, ""),
    (3, "Q3.3", "why the partial index is not used", "answer", "Q3.3", False, "which documents are in empty_only?"),
    (3, "Step 3.4a", "duplicates deleted", "state", c_dedup, False, ""),
    (3, "Step 3.4b", "unique index one_obs_per_poll", "state", c_unique, False, ""),
    (3, "Q3.4", "duplicate key error code", "answer", "Q3.4", False, "read the error of the duplicate insert"),
    (3, "Step 3.5", "TTL index on alerts", "state", c_ttl, False, ""),
    (3, "Q3.5", "why 2 minutes", "answer", "Q3.5", False, "manual: 'TTL indexes', deletion process"),
    (3, "Step 3.6", "2dsphere index", "state", c_geo, False, ""),
    (3, "Q3.6", "metres, not degrees", "answer", "Q3.6", False, "2dsphere = a sphere"),
    (4, "Q4.1", "a good case for embedding", "answer", "Q4.1", False, "small, bounded, read with its parent"),
    (4, "Step 4.2", "bucket pattern status_hourly", "state", c_hourly, False, ""),
    (4, "Step 4.3", "time-series collection status_ts", "state", c_ts, False, ""),
    (4, "Q4.4", "what bucketing costs", "answer", "Q4.4", False, "try to update ONE measurement in status_hourly"),
    (4, "Step 4.5", "validator on status_checked", "state", c_validator, False, ""),
    (4, "Q4.5", "validation error code", "answer", "Q4.5", False, "read the error of the -1 insert"),
    (5, "Step 5.1a", "live collection", "state", c_live, False, ""),
    (5, "Step 5.1b", "one commit, one abort", "state", c_tx, False, ""),
    (5, "Q5.1", "the trip of the aborted rental", "answer", "Q5.1", False, "count the trips from the empty station"),
    (5, "Step 5.2", "write concern inserts", "state", c_wc, False, ""),
    (5, "Q5.2", "a write-concern error", "answer", "Q5.2", False, "dave's trip is there"),
    (5, "Step 5.4", "events after insert / update / delete", "state", c_events, False, ""),
    (5, "Q5.4", "change streams vs Kafka", "answer", "Q5.4", False, "Kafka deck: offsets and retention"),
]


def norm(x):
    return str(x).strip().strip("`'\"").strip().strip("().").strip().lower().replace(" ", "")


def answer_ok(given, wanted):
    options = wanted if isinstance(wanted, list) else [wanted]
    for w in options:
        if isinstance(w, (int, float)) and not isinstance(w, bool):
            try:
                if abs(float(given) - w) < 1e-9:
                    return True
            except (TypeError, ValueError):
                pass
        elif norm(given) == norm(w):
            return True
    return False


def bar(pct, width=30):
    full = width * pct // 100                       # pct = right checks only (floor): full only when all right
    return "█" * full + "░" * (width - full)



def is_not_done(why):
    """A ✗ whose message says the step was not started (nothing to compare yet) counts as 'not done yet', not 'wrong'."""
    w = why.lower()
    return w.startswith(("not ", "no ", "todo ", "load ")) or " not loaded" in w or "not done yet" in w \
        or "not reachable" in w


def _n(count, word):
    return f"{count} {word}" + ("" if count == 1 else "s")


def verdict_line(label, right, total, wrong=0, empty=0, given=0, next_step="go on"):
    """Second progress line (lab rule, Thibaut 2026-12-12): the % counts RIGHT checks only (wrong, not done and
    given by a catch-up are not right) and says ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    todo = []
    if wrong:
        todo.append(f"fix the {_n(wrong, 'wrong check')} above (hint printed next to {'it' if wrong == 1 else 'each'})")
    if empty:
        todo.append(f"do the {_n(empty, 'check')} not done yet")
    if given:
        todo.append(f"redo the {_n(given, 'step')} given by the catch-up (↺) with your own code")
    rest = total - right - wrong - empty - given
    if rest > 0:
        todo.append(f"fix the {_n(rest, 'other check')} marked ✗ above")
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(todo)


def main():
    ap = argparse.ArgumentParser(description="Read-only checker of the MongoDB lab")
    ap.add_argument("part", nargs="?", type=int, choices=sorted(TITLE))
    ap.add_argument("--project", default="mongolab")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    parts = [a.part] if a.part is not None else sorted(TITLE)

    answers, answers_error = load_answers()
    if answers_error:
        print("!!", answers_error)
    need_state = any(k == "state" and p in parts for p, _, _, k, _, _, _ in CHECKS)
    state, state_error = read_state(a.project) if need_state else ({}, None)
    if state_error:
        print("!!", state_error, "\n   (the answers of my_answers.py are still checked below)")

    tot = {"ok": 0, "n": 0, "ok_s": 0, "n_s": 0, "bad": 0, "empty": 0}
    for part in parts:
        print(f"\nPart {part}: {TITLE[part]}")
        ok = n = ok_s = n_s = bad = empty = 0
        for p, cid, label, kind, key, optional, hint in CHECKS:
            if p != part:
                continue
            if kind == "answer":
                given = answers.get(key)
                if given is None:
                    good, why = False, "not answered yet: write it in student/my_answers.py"
                else:
                    good = answer_ok(given, EXPECTED["answers"][key])
                    why = "" if good else f"{given!r} is not right. Hint: {hint}"
            elif state is None:
                good, why = False, "database not reachable (see !! above)"
            else:
                try:
                    good, why = key(state)
                except (KeyError, TypeError) as exc:
                    good, why = False, f"not done yet ({type(exc).__name__})"
                if not good and why and a.verbose is False and len(why) > 160:
                    why = why[:157] + "..."
            mark = "✓" if good else "✗"
            tail = "  Well done" if good else f"  -> {why}"
            print(f"  {mark} {cid:<11} {label}{tail}")
            if optional:
                n_s += 1
                ok_s += good
            else:
                n += 1
                ok += good
                if not good and is_not_done(why):
                    empty += 1
                elif not good:
                    bad += 1
        star = f"   ★ {ok_s} / {n_s}" if n_s else ""
        print(f"  Part {part}: {ok} / {n} checks right · {bad} wrong, {empty} not done yet{star}")
        nxt = f"go to Part {part + 1}" if part + 1 in TITLE else "core lab finished: the ★ and 'Go further'"
        print("  " + verdict_line(f"Part {part}", ok, n, bad, empty, 0, nxt))
        tot["ok"] += ok
        tot["n"] += n
        tot["bad"] += bad
        tot["empty"] += empty
        tot["ok_s"] += ok_s
        tot["n_s"] += n_s
    pct = 100 * tot["ok"] // tot["n"] if tot["n"] else 0
    print(f"\nOverall: {tot['ok']} / {tot['n']} core checks right · {tot['bad']} wrong, {tot['empty']} not done yet "
          f"{bar(pct)}   ★ {tot['ok_s']} / {tot['n_s']}")
    print(verdict_line("Overall", tot["ok"], tot["n"], tot["bad"], tot["empty"], 0,
                       "every core step is right: exit ticket, then the ★ and 'Go further' if you have time"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
