"""Check YOUR Neo4j lab: what your statements left in the graph, your TODO 7.2, and student/my_answers.py.

    python student/check.py          all parts      (from the lab folder, venv active)
    python student/check.py 2        Part 2 only

Read-only: every query runs in a READ transaction; it never changes the graph nor your files.
For each step: ✓ (done and right) or ✗ (not done yet, or wrong) with a one-line hint, then
"Part N: x / y checks right · w wrong, e not done yet" then "Part N: z% right · ✓ done | ✗ not done yet: …"
(z = right checks only), and the same two lines overall with a bar of right checks. ★ = optional, counted apart.
Parts 3 and 4 are checked through your answers and the ✅ checkpoints of LAB.md (their queries only read).
Part 8 (your own graph) is judged by the other teams, not by this script.
Connection: NEO4J_URI (default neo4j://localhost:7687), NEO4J_USER, NEO4J_PASSWORD, like tools/run_cypher.py.
"""
import argparse
import ast
import importlib.util
import json
import logging
import os
import re
import sys
import warnings
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXPECTED = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))
try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass

TITLE = {0: "warm-up quiz", 1: "from tables to a graph", 2: "load the data", 3: "pattern matching",
         4: "paths", 5: "graph algorithms", 6: "indexes and plans", 7: "GraphRAG"}

STATE_QUERIES = {
    "constraints": "SHOW CONSTRAINTS YIELD name, labelsOrTypes, properties, type "
                   "RETURN collect({labels: labelsOrTypes, props: properties, type: type}) AS v",
    "indexes": "SHOW INDEXES YIELD name, type, labelsOrTypes, properties, owningConstraint "
               "RETURN collect({name: name, type: type, labels: labelsOrTypes, props: properties, "
               "owned: owningConstraint IS NOT NULL}) AS v",
    "stations": "MATCH (s:Station) RETURN count(s) AS v",
    "areas": "MATCH (a:Area) RETURN {n: count(a), paris: sum(CASE WHEN a.code <= 20 THEN 1 ELSE 0 END)} AS v",
    "in_area_n": "MATCH (:Station)-[r:IN_AREA]->(:Area) RETURN count(r) AS v",
    "trips": "MATCH ()-[t:TRIP]->() RETURN count(t) AS v",
    "near": "MATCH ()-[n:NEAR]->() RETURN {n: count(n), avg: round(avg(n.meters))} AS v",
    "flow": "MATCH (a)-[f:FLOW]->(b) RETURN {n: count(f), trips: sum(f.trips), max: max(f.trips), "
            "self: sum(CASE WHEN a = b THEN 1 ELSE 0 END)} AS v",
    "community": "MATCH (s:Station) RETURN {with: count(s.community), communities: count(DISTINCT s.community)} AS v",
    "datasets": "MATCH (d:Dataset) RETURN count(d) AS v",
    "issue74": "MATCH (:Dataset {name: 'raw.station_information'})-[:HAS_ISSUE]->(i:Issue) "
               "RETURN collect({name: i.name, status: i.status, searchable: i:Searchable}) AS v",
    "hits72": "MATCH (n:Searchable) WHERE coalesce(n.name, n.title) IN $names RETURN collect(elementId(n)) AS v",
}


def connect():
    try:
        from neo4j import GraphDatabase
    except ImportError:
        return None, "the neo4j driver is missing: activate the venv, pip install -r student/requirements.txt"
    warnings.simplefilter("ignore")
    logging.getLogger("neo4j").setLevel(logging.ERROR)
    try:
        drv = GraphDatabase.driver(os.environ.get("NEO4J_URI", "neo4j://localhost:7687"),
                                   auth=(os.environ.get("NEO4J_USER", "neo4j"),
                                         os.environ.get("NEO4J_PASSWORD", "neo4j-lab-2027")),
                                   warn_notification_severity="OFF")
        drv.verify_connectivity()
        return drv, None
    except Exception as exc:  # noqa: BLE001
        return None, (f"cannot reach Neo4j ({type(exc).__name__}): the lab is not started yet? "
                      "`docker compose up -d`, then `python tools/check_env.py` (Setup section of LAB.md)")


def read(drv, query, **params):
    def work(tx):
        rec = tx.run(query, **params).single()
        return rec["v"] if rec else None
    with drv.session() as s:
        return s.execute_read(work)


def read_state(drv):
    st = {}
    for key, q in STATE_QUERIES.items():
        if key == "hits72":
            continue
        try:
            st[key] = read(drv, q)
        except Exception as exc:  # noqa: BLE001
            st[key] = None
            st.setdefault("_errors", []).append(f"{key}: {type(exc).__name__}")
    return st


# ------------------------------------------------------------------------------------------- state checks
def c_constraints(st, drv):
    got = {(tuple(c["labels"] or []), tuple(c["props"] or [])) for c in st["constraints"] or [] if "UNIQUE" in c["type"]}
    need = {(("Station",), ("station_id",)), (("Area",), ("code",))}
    missing = need - got
    return not missing, f"missing unique constraint(s): {sorted(missing)}: run Part 2.1 of my_lab.cypher"


def c_stations(st, drv):
    return st["stations"] == EXPECTED["stations"], f"{st['stations']} stations: run the given load of 2.2"


def _no_stations(st):
    """A load that MATCHes stations writes nothing when 2.2 was not run: say so before any other hint."""
    if not st["stations"]:
        return "no :Station yet, so this load wrote nothing: run 2.1 (constraints) then 2.2 (stations) first, then this step"
    return ""


def c_areas(st, drv):
    a = st["areas"]
    if a["n"] == 0:
        return False, _no_stations(st) or "no :Area yet (2.3): the area = station code without its last 3 digits"
    if a != EXPECTED["areas"]:
        return False, f"{a['n']} areas, {a['paris']} with code <= 20: cut the LAST 3 digits (left(code, size - 3))"
    if st["in_area_n"] != EXPECTED["stations"]:
        return False, f"{st['in_area_n']} IN_AREA relationships: one per station (MERGE (s)-[:IN_AREA]->(a))"
    return True, ""


def c_trips(st, drv):
    n = st["trips"]
    if n == 0:
        return False, _no_stations(st) or "no TRIP yet (2.4): complete the blanks, then run the LOAD CSV ... IN TRANSACTIONS"
    if n > EXPECTED["trips"]:
        return False, (f"{n} TRIP relationships: more than the file allows, loaded twice. "
                       "Delete them (MATCH ()-[t:TRIP]->() DELETE t), then run the 2.4 load once")
    return n == EXPECTED["trips"], f"{n} TRIP relationships: end station = toInteger(row.end_station_id)"


def c_near(st, drv):
    v = st["near"]
    if v["n"] == 0:
        return False, _no_stations(st) or "no NEAR yet: run the given load of 2.6"
    return v == EXPECTED["near"], f"NEAR = {v}: one relationship per pair (a.station_id < b.station_id), loaded once"


def c_flow(st, drv):
    v = st["flow"]
    if v["n"] == 0:
        return False, (_no_stations(st) or ("no TRIP yet, so FLOW has nothing to read: load 2.4 first, then 2.7" if not st["trips"] else
                       "no FLOW yet (2.7): MATCH (a)-[t:TRIP]->(b) WHERE a <> b WITH a, b, count(t) ... CREATE"))
    if v["self"]:
        return False, f"{v['self']} FLOW from a station to itself: keep origin <> destination"
    if v["trips"] > EXPECTED["flow"]["trips"]:
        return False, (f"FLOW = {v['n']} relationships carrying {v['trips']} trips: more than the TRIP load, run twice. "
                       "Delete them (MATCH ()-[f:FLOW]->() DELETE f), then run 2.7 once")
    return v == EXPECTED["flow"], (f"FLOW = {v['n']} relationships, {v['trips']} trips, max {v['max']}: "
                                    "one per (origin, destination), created once")


def c_community(st, drv):
    v = st["community"]
    if not v["with"]:
        return False, "no `community` property yet: gds.leiden.write(..., writeProperty: 'community') (5.6)"
    return v["with"] == EXPECTED["stations"], f"{v['with']} stations have a community (all {EXPECTED['stations']} should)"


def _idx(st, typ, label, prop):
    return [i for i in st["indexes"] or [] if i["type"] == typ and (i["labels"] or []) == [label]
            and (i["props"] or []) == [prop]]


def c_my_index(st, drv):
    own = [i for i in _idx(st, "RANGE", "Station", "name") if not i["owned"]]
    return bool(own), "no RANGE index on :Station(name): the CREATE INDEX of 2.1 (recreate it after 6.5)"


def c_code_index(st, drv):
    return bool(_idx(st, "RANGE", "Station", "code")), "CREATE INDEX station_code FOR (s:Station) ON (s.code) (6.3)"


def c_text_point(st, drv):
    t = _idx(st, "TEXT", "Station", "name")
    p = _idx(st, "POINT", "Station", "location")
    if not t:
        return False, "no TEXT index on :Station(name) (6.4; recreate it after 6.5)"
    return bool(p), "no POINT index on :Station(location) (6.4)"


def c_context(st, drv):
    n = st["datasets"]
    if not n:
        return False, "context layer not loaded: python tools/run_cypher.py data/context-layer.cypher (7.1)"
    return n == EXPECTED["datasets"], f"{n} :Dataset nodes (8 expected): load data/context-layer.cypher once"


def _student_expand_query():
    """EXPAND_QUERY of student/graphrag.py, read as text (the script is not run)."""
    src = (HERE / "graphrag.py").read_text(encoding="utf-8")
    for node in ast.parse(src).body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "EXPAND_QUERY" for t in node.targets):
            return ast.literal_eval(node.value)
    return None


def c_expand(st, drv):
    q = _student_expand_query()
    if not q:
        return False, "EXPAND_QUERY not found in student/graphrag.py"
    if re.search(r"^\s*//\s*TODO 7\.2", q, re.M):
        return False, "TODO 7.2 still there: replace the placeholder EXPAND_QUERY (LAB.md hints for 7.2)"
    if not st["datasets"]:
        return False, "load the context layer first (7.1)"
    ids = read(drv, STATE_QUERIES["hits72"], names=EXPECTED["hits72"])
    try:
        with drv.session() as s:
            rows = s.execute_read(lambda tx: tx.run(q, ids=ids).data())
    except Exception as exc:  # noqa: BLE001
        return False, f"your EXPAND_QUERY fails: {type(exc).__name__}: {str(exc)[:120]}"
    row = next((r for r in rows if r.get("dataset") == EXPECTED["expand"]["dataset"]), None)
    if row is None:
        return False, f"no row for {EXPECTED['expand']['dataset']} (datasets returned: {[r.get('dataset') for r in rows]})"
    if row.get("owner") != EXPECTED["expand"]["owner"]:
        return False, f"owner = {row.get('owner')!r}: follow (d)-[:OWNED_BY]->(t:Team)"
    issues = row.get("open_issues") or []
    # 2 issues upstream in the given context layer; one more once you add the 7.4 issue (it is upstream too)
    want = read(drv, "MATCH (d:Dataset {name: $ds})-[:USES|DERIVED_FROM]->*(:Dataset)-[:HAS_ISSUE]->"
                     "(i:Issue {status: 'open'}) RETURN count(DISTINCT i) AS v", ds=EXPECTED["expand"]["dataset"])
    if len(issues) != want:
        return False, (f"{len(issues)} open issue(s): follow USES|DERIVED_FROM ZERO or more times (->*) "
                       "upstream, keep status 'open', one entry per issue")
    vias = [i.get("via") or [] for i in issues if isinstance(i, dict)]
    if (len(vias) != len(issues) or not all(v and v[0] == row["dataset"] for v in vias)
            or not any(EXPECTED["expand"]["via_contains"] in v for v in vias)):
        return False, "each issue needs `via` = the dataset names along the lineage path (nodes(lineage))"
    return True, ""


def c_issue74(st, drv):
    v = st["issue74"] or []
    if not v:
        return False, "no issue on raw.station_information yet: run the 7.4 skeleton, then ask again"
    if not any(i["status"] == "open" and i["searchable"] for i in v):
        return False, "the new issue must be :Issue:Searchable with status 'open' (copy the skeleton)"
    return True, ""


# (part, id, label, kind, key, optional, hint)
CHECKS = [
    (0, "P0.1", "3 hops in PostgreSQL", "answer", "P0.1", False, "the PostgreSQL box at the end of Part 4"),
    (0, "P0.2", "the cost of an index", "answer", "P0.2", False, "what happens at each INSERT?"),
    (0, "P0.3", "relationships as data", "answer", "P0.3", False, "deck S8: the four NoSQL families"),
    (0, "P0.4", "ACID or BASE", "answer", "P0.4", False, "BASE comes with partitions and replicas"),
    (0, "P0.5", "the cost of a join", "answer", "P0.5", False, "a join is computed, a relationship is stored"),
    (1, "Q1.2", "trip as a node", "answer", "Q1.2", False, "what else could a trip point to?"),
    (1, "Q1.4", "Area: node or property", "answer", "Q1.4", False, "look at the questions of 3.5 and 5.6"),
    (1, "Q1.5", "NEAR stored or computed", "answer", "Q1.5", False, "how many distances per hop if not stored?"),
    (1, "Q1.6", "relational cousin of FLOW", "answer", "Q1.6", False, "a stored, pre-computed query result"),
    (2, "Step 2.1", "unique constraints", "state", c_constraints, False, ""),
    (2, "Step 2.2", "stations loaded", "state", c_stations, False, ""),
    (2, "Step 2.3", "areas and IN_AREA", "state", c_areas, False, ""),
    (2, "Step 2.4-2.5", "TRIP relationships", "state", c_trips, False, ""),
    (2, "Q2.5", "foreign-key behaviour", "answer", "Q2.5", False, "what does MATCH do when it finds nothing?"),
    (2, "Step 2.6", "NEAR relationships", "state", c_near, False, ""),
    (2, "Q2.6", "a.station_id < b.station_id", "answer", "Q2.6", False, "count the pairs with and without it"),
    (2, "Step 2.7", "FLOW relationships", "state", c_flow, False, ""),
    (3, "Q3.5", "joins of 3.5 in SQL", "answer", "Q3.5", False, "one join per arrow of the pattern"),
    (4, "Q4.1", "the 65th station", "answer", "Q4.1", False, "paths never reuse a relationship; nodes?"),
    (4, "Q4.1b", "unbounded *", "answer", "Q4.1b", False, "8, 88, 944, 9,668..."),
    (4, "Q4.2", "fewest hops vs meters", "answer", "Q4.2", False, "4.3 gives min and max meters"),
    (4, "Q4.4", "no path to Mondor", "answer", "Q4.4", False, "Part 5.2: components"),
    (5, "Q5.2", "Mondor's neighbour", "answer", "Q5.2", False, "collect the names of Mondor's component (5.2)"),
    (5, "Step 5.6 ★", "communities written", "state", c_community, True, ""),
    (5, "Q5.6", "geographic communities", "answer", "Q5.6", False, "how were the trips generated? (story)"),
    (6, "Q6.1", "the index you created", "answer", "Q6.1", False, "SHOW INDEXES: owningConstraint is null"),
    (6, "Step 6.3", "index on code", "state", c_code_index, False, ""),
    (6, "Step 6.4", "text and point indexes", "state", c_text_point, False, ""),
    (6, "Step 6.5", "name index recreated", "state", c_my_index, False, ""),
    (6, "Q6.5", "the planner trap", "answer", "Q6.5", False, "compare the two EXPLAIN plans"),
    (6, "Q6.6", "most db hits in 3.5", "answer", "Q6.6", False, "read the dbHits column of the PROFILE"),
    (7, "Step 7.1", "context layer loaded", "state", c_context, False, ""),
    (7, "Step 7.2", "your EXPAND_QUERY", "state", c_expand, False, ""),
    (7, "Q7.3", "what vector search misses", "answer", "Q7.3", False, "where is the outage stored?"),
    (7, "Step 7.4", "your new issue", "state", c_issue74, False, ""),
    (7, "Q7.4", "what you did not have to do", "answer", "Q7.4", False, "compare with fine-tuning"),
    (7, "Q7.5", "real embeddings", "answer", "Q7.5", False, "which function turns text into a vector?"),
]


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
    except Exception as exc:  # noqa: BLE001
        return {}, f"student/my_answers.py cannot be read ({type(exc).__name__}: {exc}): fix the line it names"


def norm(x):
    return re.sub(r"[\s`'\"().\-–]", "", str(x)).lower()


def answer_ok(given, wanted):
    for w in (wanted if isinstance(wanted, list) else [wanted]):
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
    ap = argparse.ArgumentParser(description="Read-only checker of the Neo4j lab")
    ap.add_argument("part", nargs="?", type=int, choices=sorted(TITLE))
    a = ap.parse_args()
    parts = [a.part] if a.part is not None else sorted(TITLE)

    answers, err = load_answers()
    if err:
        print("!!", err)
    drv, derr = (None, None)
    if any(k == "state" and p in parts for p, _, _, k, _, _, _ in CHECKS):
        drv, derr = connect()
    if derr:
        print("!!", derr, "\n   (the answers of my_answers.py are still checked below)")
    st = read_state(drv) if drv else None

    tot = [0, 0, 0, 0, 0, 0]                        # right, total, ★ right, ★ total, wrong, not done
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
            elif st is None:
                good, why = False, "Neo4j not reachable (see !! above)"
            else:
                try:
                    good, why = key(st, drv)
                except (KeyError, TypeError) as exc:
                    good, why = False, f"not done yet ({type(exc).__name__})"
            print(f"  {'✓' if good else '✗'} {cid:<13} {label}" + ("  Well done" if good else f"  -> {why}"))
            if optional:
                n_s, ok_s = n_s + 1, ok_s + good
            else:
                n, ok = n + 1, ok + good
                if not good and is_not_done(why):
                    empty += 1
                elif not good:
                    bad += 1
        print(f"  Part {part}: {ok} / {n} checks right · {bad} wrong, {empty} not done yet"
              + (f"   ★ {ok_s} / {n_s}" if n_s else ""))
        nxt = f"go to Part {part + 1}" if part + 1 in TITLE else "core lab finished"
        print("  " + verdict_line(f"Part {part}", ok, n, bad, empty, 0, nxt))
        tot = [tot[0] + ok, tot[1] + n, tot[2] + ok_s, tot[3] + n_s, tot[4] + bad, tot[5] + empty]
    if drv:
        drv.close()
    pct = 100 * tot[0] // tot[1] if tot[1] else 0
    print(f"\nOverall: {tot[0]} / {tot[1]} core checks right · {tot[4]} wrong, {tot[5]} not done yet "
          f"{bar(pct)}   ★ {tot[2]} / {tot[3]}")
    print(verdict_line("Overall", tot[0], tot[1], tot[4], tot[5], 0,
                       "every core step is right: Part 8, your own graph"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
