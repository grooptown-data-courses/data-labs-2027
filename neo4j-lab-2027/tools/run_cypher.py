#!/usr/bin/env python3
"""Run a .cypher file statement by statement and print every result as a small table.

    python -I tools/run_cypher.py solutions/02_match_aggregate.cypher
    python -I tools/run_cypher.py --max-rows 50 my_queries.cypher

Connection: NEO4J_URI (default neo4j://localhost:7687), NEO4J_USER (neo4j), NEO4J_PASSWORD (neo4j-lab-2027).
Statements end with a ';' at the end of a line. Lines starting with '//' are comments; a comment line
'// ---' followed by text is printed as a section title. EXPLAIN / PROFILE plans are printed as a tree.
Some solution files contain statements that fail ON PURPOSE (constraint violations): errors are printed
and the run continues; --strict makes the exit code non-zero when any statement failed.
Used by the teacher to produce expected/*.out.txt; students can use it too (or paste into the Browser).
"""
import argparse
import logging
import os
import re
import sys
import time
import warnings

try:
    from neo4j import GraphDatabase, Query
except ImportError:
    sys.exit("The Neo4j Python driver is missing: pip install -r student/requirements.txt")


STABLE = False  # --no-timing: also mask internal ids, so that two runs give byte-identical outputs


def stable(text):
    if not STABLE:
        return text
    text = re.sub(r"\banon_\d+", "anon_#", text)                 # planner's anonymous variable names
    return re.sub(r"([Nn]ode[(<])\d+([)>])", r"\1#\2", text)       # internal node ids in error messages


def stable_hits(op, hits):
    """--no-timing: the db hits of an Expand operator depend on how the store lays out the relationship chains
    (214,856 then 264,506 for the same query on two installs, fix-637), so print only the order of magnitude
    ('~1e5'). Every other counter is exact and stable (the 1,527 / 7 / 2 cited in LAB.md)."""
    if not STABLE or not isinstance(hits, int) or "Expand" not in op or hits < 10:
        return hits
    return f"~1e{len(str(hits)) - 1}"


def split_statements(text):
    stmts, buf = [], []
    for line in text.splitlines():
        stripped = line.strip()
        if not buf and stripped.startswith("// ---"):
            stmts.append(("title", stripped[6:].strip()))
            continue
        if not buf and (stripped.startswith("//") or not stripped):
            continue
        buf.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(buf).strip()
            stmts.append(("query", stmt[:-1].strip()))
            buf = []
    if buf and "\n".join(buf).strip():
        stmts.append(("query", "\n".join(buf).strip()))
    return stmts


def fmt(v):
    if isinstance(v, float):
        if v.is_integer() and abs(v) < 1e15:
            return str(int(v))
        return f"{v:.4g}" if abs(v) < 1e4 else f"{v:.0f}"
    if isinstance(v, list):
        inner = ", ".join(fmt(x) for x in v[:8])
        return "[" + inner + (", …" if len(v) > 8 else "") + "]"
    if hasattr(v, "labels"):           # Node
        props = dict(v)
        key = props.get("name") or props.get("title") or props.get("station_id")
        return f"({':'.join(sorted(v.labels))} {key})"
    if hasattr(v, "nodes") and hasattr(v, "relationships"):   # Path
        return f"<path of {len(v.relationships)} rel>"
    if hasattr(v, "type") and hasattr(v, "start_node"):       # Relationship
        return f"[:{v.type}]"
    s = str(v)
    return s if len(s) <= 60 else s[:57] + "…"


def print_table(keys, rows, max_rows):
    cells = [[fmt(r[k]) for k in keys] for r in rows[:max_rows]]
    widths = [max([len(k)] + [len(c[i]) for c in cells]) for i, k in enumerate(keys)]
    line = " | ".join(k.ljust(w) for k, w in zip(keys, widths))
    print(line)
    print("-+-".join("-" * w for w in widths))
    for c in cells:
        print(" | ".join(x.ljust(w) for x, w in zip(c, widths)))
    more = f" (showing {max_rows})" if len(rows) > max_rows else ""
    print(f"({len(rows)} row{'s' if len(rows) != 1 else ''}{more})")


def print_plan(plan, depth=0, profiled=False):
    if plan is None:
        return
    args = plan.get("args", {}) if isinstance(plan, dict) else {}
    op = plan.get("operatorType", "?") if isinstance(plan, dict) else str(plan)
    op = op.split("@")[0]
    details = args.get("Details", "")
    extra = ""
    if profiled:
        extra = f"  rows={plan.get('rows', '?')} dbHits={stable_hits(op, plan.get('dbHits', '?'))}"
    else:
        est = args.get("EstimatedRows")
        extra = f"  estRows={est:.0f}" if isinstance(est, (int, float)) else ""
    print("  " * depth + f"+ {op}" + stable(f"  [{details}]" if details else "")[:140] + extra)
    for child in plan.get("children", []):
        print_plan(child, depth + 1, profiled)


def main():
    warnings.simplefilter("ignore")
    logging.getLogger("neo4j").setLevel(logging.ERROR)   # the driver repeats server notifications as warnings; we print them ourselves
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--max-rows", type=int, default=25)
    ap.add_argument("--timeout", type=float, default=60, help="seconds before a query is cancelled (default 60; 0 = use the server's db.transaction.timeout)")
    ap.add_argument("--strict", action="store_true", help="exit 1 if any statement failed")
    ap.add_argument("--no-timing", action="store_true", help="no timings, internal ids masked (outputs comparable with expected/)")
    a = ap.parse_args()
    global STABLE
    STABLE = a.no_timing
    uri = os.environ.get("NEO4J_URI", "neo4j://localhost:7687")
    auth = (os.environ.get("NEO4J_USER", "neo4j"), os.environ.get("NEO4J_PASSWORD", "neo4j-lab-2027"))
    with open(a.file, encoding="utf-8") as f:
        stmts = split_statements(f.read())
    failed = 0
    with GraphDatabase.driver(uri, auth=auth, warn_notification_severity="OFF") as driver:
        driver.verify_connectivity()
        n = 0
        for kind, s in stmts:
            if kind == "title":
                print(f"\n=== {s} ===")
                continue
            n += 1
            print(f"\n-- [{n}] " + s.replace("\n", "\n--     "))
            t0 = time.time()
            try:
                with driver.session(database="neo4j") as session:
                    res = session.run(Query(s, timeout=a.timeout if a.timeout > 0 else None))
                    rows = list(res)
                    keys = res.keys()
                    summary = res.consume()
            except Exception as e:  # noqa: BLE001 - show the server message and continue
                failed += 1
                code = getattr(e, "code", type(e).__name__)
                msg = " ".join(str(getattr(e, "message", e)).split())
                print(f"ERROR {code}: {stable(msg)[:400]}")
                continue
            dt = time.time() - t0
            if keys:
                print_table(keys, rows, a.max_rows)
            c = summary.counters
            changes = {k: v for k, v in vars(c).items() if isinstance(v, int) and v and not k.startswith("_")}
            if changes:
                print("changes: " + ", ".join(f"{k}={v}" for k, v in sorted(changes.items())))
            if summary.profile:
                print("PROFILE plan:")
                print_plan(summary.profile, profiled=True)
            elif summary.plan:
                print("EXPLAIN plan:")
                print_plan(summary.plan)
            for note in (summary.gql_status_objects or []):
                code = getattr(note, "gql_status", "")
                if code and not code.startswith(("00", "02")):
                    print(f"notification {code}: {getattr(note, 'status_description', '')[:200]}")
            if not a.no_timing:
                print(f"({dt * 1000:.0f} ms)")
    print(f"\n{n} statements, {failed} error(s)")
    return 1 if (a.strict and failed) else 0


if __name__ == "__main__":
    sys.exit(main())
