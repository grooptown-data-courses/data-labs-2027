"""Check your ELK lab: is each step done, and do your queries return the right results?

    python student/check.py            # episodes 1 to 6 of LAB.md, then a progress line for the whole lab
    python student/check.py 2          # only Episode 2 (any of 1 2 3 4 5 6, or A B C for the advanced lab)
    python student/check.py --advanced # parts A, B and C of advanced/LAB-ADVANCED.md
    python student/check.py 2 --queries FILE   # read your requests from FILE (wins over everything else)

How it works
  * Steps that BUILD something (an index, an analyzer, a pipeline, a template, a dashboard...) are read
    directly from your cluster.
  * Steps that ASK something (a search, an aggregation, an ES|QL query) are checked from YOUR request,
    written under its ### header in the Kibana Console:
      1. once, at the start: Console > Import requests > student/console_start.txt (the ### step headers);
      2. before each check: Console > Export requests (downloads console_export.txt).
    The checker reads the NEWEST of student/my_queries.es and ~/Downloads/console_export*.txt (also the
    XDG download folder on Linux and /mnt/c/Users/*/Downloads on WSL; LAB_DOWNLOADS=dir1:dir2 replaces
    that list), says which file it read and warns when that export is more than 2 h old. Pasting your
    requests into student/my_queries.es still works (fallback). The checker runs them and compares the
    result (hit count, first ids, aggregation values) with the reference values of
    student/checkpoints.json, computed on the lab dataset.
  * Written questions (predict, why, compare) are not machine-checked: their answers are in
    student/ANSWERS.md (open them only after you tried).

READ-ONLY: the checker never creates, changes or deletes anything. From your requests it only runs
searches, counts, _analyze, _explain, _simulate and ES|QL queries; any other request is skipped.
Standard library only (Python >= 3.10). Run it from the lab folder (elk-lab-2027/).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAB = HERE.parent
sys.path.insert(0, str(HERE))
import labenv  # noqa: E402

try:  # ✓ / ✗ on old Windows consoles
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

OK, KO = "✓", "✗"
QUERIES = HERE / "my_queries.es"
CONSOLE_START = HERE / "console_start.txt"      # the ### step headers, to Import once into the Kibana Console
EXPORT_GLOB = "console_export*.txt"             # Kibana Console > Export requests (Chrome adds " (1)", " (2)"...)
STALE_HOURS = 2
CHECKPOINTS = HERE / "checkpoints.json"
PARIS_MIDNIGHT_16 = 1794783600000          # 2026-11-16T00:00+01:00 in epoch ms
READ_SEGMENTS = {"_search", "_count", "_query", "_analyze", "_explain", "_simulate", "_field_caps",
                 "_msearch", "_mget", "_validate"}
TITLES = {"1": "analysis and mapping", "2": "Query DSL", "3": "ingest pipeline, enrich, data stream, ILM",
          "4": "aggregations and ES|QL", "5": "Kibana dashboard", "6": "full-text search on tickets (stretch)",
          "A": "semantic and hybrid search (advanced)", "B": "relevance evaluation (advanced)",
          "C": "Agent Builder tools, MCP, least privilege (advanced)"}
# Written questions per episode (answers in ANSWERS.md / advanced/ANSWERS.md, not machine-checked)
WRITTEN = {"1": "1.1, 1.2, 1.4, 1.6, Q1", "2": "2.3 (score and cache), 2.6 (BM25), Q2",
           "3": "3.5 (from when are the 90 days counted?), 3.7 (second run), Q3",
           "4": "4.3 (the order trap), 4.4 (estimate), 4.5a (integer division), Q4", "5": "5.3 (what links the objects), Q5, W",
           "6": "6.2 (why T019?)", "A": "A.1, A.2, A.3, A.4, A.5", "B": "B.2a, B.2b, B.2c, B.3, B.4",
           "C": "C.1, C.4, C.5, C.6 (where is access decided?)"}


# --------------------------------------------------------------------------------------------- HTTP
class Cluster:
    def __init__(self):
        self.s = labenv.settings()
        self.h = labenv.auth_header(self.s)

    def call(self, method: str, path: str, body=None, kibana: bool = False, timeout: int = 60):
        base = self.s["kibana_url"] if kibana else self.s["es_url"]
        headers = {"Content-Type": "application/json", **self.h}
        if kibana:
            headers.update({"kbn-xsrf": "elk-lab-check", "x-elastic-internal-origin": "kibana"})
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(base + "/" + path.lstrip("/"), data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                txt = r.read().decode()
                status = r.status
        except urllib.error.HTTPError as e:
            txt, status = e.read().decode(), e.code
        except (urllib.error.URLError, OSError) as e:
            return 0, {"error": str(e)}
        try:
            return status, json.loads(txt) if txt else {}
        except json.JSONDecodeError:
            return status, {"text": txt}

    def get(self, path, **kw):
        return self.call("GET", path, **kw)


# ------------------------------------------------------------------------------- my_queries.es
def parse_requests(text: str):
    """Kibana Console text -> [(method, path, body text)]; same rules as tools/devtools.py."""
    text = re.sub(r'"""(.*?)"""', lambda m: json.dumps(m.group(1).strip()), text, flags=re.S)
    reqs, cur = [], None
    for line in text.splitlines():
        s = line.strip()
        m = re.match(r"^(GET|PUT|POST|DELETE|HEAD|PATCH)\s+(\S+)", s)
        if m:
            cur = [m.group(1), m.group(2), []]
            reqs.append(cur)
        elif s.startswith("#") or s.startswith("//"):
            continue
        elif cur is not None:
            cur[2].append(line)
    return [(m, p, "\n".join(b).strip()) for m, p, b in reqs]


HEADER = re.compile(r"^\s*(?:#+\s*)?###\s+(\S+)")   # "### 2.1a" or "# ### 2.1a" (both are Console comments)


def sections(path: Path) -> dict:
    if not path.exists():
        return {}
    out, cur = {}, None
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = HEADER.match(line)
        if m:
            cur = m.group(1)
            out[cur] = []
        elif cur:
            out[cur].append(line)
    return {k: parse_requests("\n".join(v)) for k, v in out.items()}


def download_dirs() -> list[Path]:
    """Folders where the browser saves the Console export. LAB_DOWNLOADS=dir1:dir2 replaces the whole list."""
    env = os.environ.get("LAB_DOWNLOADS")
    if env is not None:
        return [Path(p).expanduser() for p in env.split(os.pathsep) if p]
    home = Path.home()
    dirs = [home / "Downloads"]
    xdg = home / ".config" / "user-dirs.dirs"          # Linux in another language: ~/Téléchargements...
    try:
        m = re.search(r'^XDG_DOWNLOAD_DIR="(.+)"', xdg.read_text(encoding="utf-8"), re.M) if xdg.exists() else None
        if m:
            dirs.append(Path(m.group(1).replace("$HOME", str(home))))
    except OSError:
        pass
    try:                                                   # WSL: the Windows browser saves to C:\Users\<you>\Downloads
        if Path("/mnt/c/Users").is_dir():
            dirs += sorted(Path("/mnt/c/Users").glob("*/Downloads"))
    except OSError:
        pass
    seen, out = set(), []
    for d in dirs:
        if d not in seen:
            seen.add(d)
            out.append(d)
    return out


def find_exports() -> list[Path]:
    found = []
    for d in download_dirs():
        try:
            found += [p for p in d.glob(EXPORT_GLOB) if p.is_file()]
        except OSError:
            continue
    return found


def ago(seconds: float) -> str:
    m = int(max(seconds, 0) // 60)
    return "just now" if m < 1 else f"{m} min ago" if m < 120 else f"{m // 60} h {m % 60:02d} ago" if m < 2880 \
        else f"{m // 1440} days ago"


def pick_queries(explicit: str | None, now: float | None = None) -> tuple[Path, list[str]]:
    """Which file holds the student's requests: --queries, else the NEWEST of my_queries.es and the Console
    exports that have ### headers. Returns (path, lines to print)."""
    now = time.time() if now is None else now
    if explicit:
        p = Path(explicit).expanduser()
        return p, [f"Your requests: {p} (given with --queries)"
                   + ("" if p.exists() else "  ✗ file not found: every query step will be 'not done yet'")]
    notes, cands = [], []
    for p in find_exports():
        if sections(p):
            cands.append(p)
        else:
            notes.append(f"  ⚠ ignored {p.name}: it has no ### step headers. In the Console: Import requests > "
                         f"student/console_start.txt (once), write each request under its header, Export again.")
    if QUERIES.exists():
        cands.append(QUERIES)
    if not cands:
        return QUERIES, notes + ["Your requests: none found. In the Kibana Console: Import requests > "
                                 "student/console_start.txt, write your requests, then Export requests."]
    best = max(cands, key=lambda p: p.stat().st_mtime)
    age = now - best.stat().st_mtime
    saved = time.strftime("%H:%M", time.localtime(best.stat().st_mtime))
    if best == QUERIES:
        has_req = any(sections(QUERIES).values())
        head = f"Your requests: student/my_queries.es (saved {saved}, {ago(age)})"
        if len(cands) > 1:
            head += " (newer than your Console export, so it wins)"
        elif not has_req:
            head += ("\n  Tip: in the Kibana Console click Export requests: the checker then reads "
                     "console_export.txt from your Downloads folder (no copy-paste)")
        return QUERIES, [head] + notes
    lines = [f"Your requests: {best} (Kibana Console export, saved {saved}, {ago(age)})"]
    if age > STALE_HOURS * 3600:
        lines.append(f"  ⚠ this export is more than {STALE_HOURS} h old: click Export requests in the Console "
                     "again, then run the checker (it reads the newest file)")
    return best, lines + notes


def is_read_only(method: str, path: str) -> bool:
    if path.startswith("kbn:"):
        return False
    parts = urllib.parse.urlsplit(path).path.strip("/").split("/")
    if method in ("GET", "HEAD"):
        return not any(p in ("_bulk", "_reindex", "_delete_by_query", "_update_by_query") for p in parts)
    return method == "POST" and any(p in READ_SEGMENTS for p in parts)


def run_section(c: Cluster, reqs):
    """Run the student's requests; return (list of (body, response), problem or None)."""
    if not reqs:
        return [], "not done yet"
    out = []
    for method, path, body in reqs:
        if not is_read_only(method, path):
            return out, f"skipped `{method} {path}`: the checker only runs read requests (search, count, ES|QL)"
        u = urllib.parse.urlsplit(path)
        q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query) if k not in ("filter_path", "format")]
        p = u.path + ("?" + urllib.parse.urlencode(q) if q else "")
        try:
            b = json.loads(body) if body else None
        except json.JSONDecodeError as e:
            return out, f"your request body is not valid JSON ({e.msg}, line {e.lineno})"
        st, resp = c.call("POST" if b is not None and method == "GET" else method, p, b)
        if not 200 <= st < 300:
            reason = resp.get("error", {}).get("reason") if isinstance(resp.get("error"), dict) else resp.get("error")
            return out, f"your request failed: HTTP {st} {str(reason)[:140]}"
        out.append((b or {}, resp))
    return out, None


# --------------------------------------------------------------------------------- extractors
def walk(o):
    yield o
    if isinstance(o, dict):
        for v in o.values():
            yield from walk(v)
    elif isinstance(o, list):
        for v in o:
            yield from walk(v)


def total(r):
    t = r.get("hits", {}).get("total")
    return t.get("value") if isinstance(t, dict) else t


def ids(r, k=None):
    return [h.get("_id") for h in r.get("hits", {}).get("hits", [])][:k]


def bucket_lists(r):
    return [o["buckets"] for o in walk(r.get("aggregations", {})) if isinstance(o, dict)
            and isinstance(o.get("buckets"), list)]


def first_value(b: dict):
    """First metric value inside a bucket (avg, bucket_script...)."""
    for k, v in b.items():
        if isinstance(v, dict) and isinstance(v.get("value"), (int, float)) and k not in ("doc_count",):
            return v["value"]
    return None


def rows(r):
    cols = [c["name"] for c in r.get("columns", [])]
    types = [c.get("type") for c in r.get("columns", [])]
    return cols, types, [dict(zip(cols, v)) for v in r.get("values", [])]


def col_of(r, pred):
    cols, types, rs = rows(r)
    for c, t in zip(cols, types):
        vals = [x[c] for x in rs]
        if vals and pred(t, vals):
            return vals
    return []


def is_name(t, vals):
    return t in ("keyword", "text") and all(isinstance(v, str) and not v.isdigit() for v in vals if v is not None)


def is_share(t, vals):
    return t == "double" and all(isinstance(v, (int, float)) and 0 <= v <= 1 for v in vals)


def has_key(body, key):
    return any(isinstance(o, dict) and key in o for o in walk(body))


LEAVES = ("match", "term", "match_phrase", "multi_match", "query_string", "terms")


def leaf(b):
    """'type:field' of the first full-text / term clause of the request body, e.g. 'term:name.keyword'."""
    for o in walk(b.get("query", {}) if isinstance(b, dict) else {}):
        if isinstance(o, dict):
            for t in LEAVES:
                if isinstance(o.get(t), dict) and o[t]:
                    return f"{t}:{next(iter(o[t]))}"
    return None


def operator_and(b):
    return any(isinstance(o, dict) and str(o.get("operator", "")).lower() == "and" for o in walk(b))


def ex_hits(res):
    b, r = res[-1]
    return {"total": total(r), "query": leaf(b)}


def ex_hits_ids(res):
    b, r = res[-1]
    return {"total": total(r), "ids_set": sorted(ids(r)), "query": leaf(b)}


def ex_hits_ids_and(res):
    b, r = res[-1]
    return {**ex_hits_ids(res), "operator_and": operator_and(b)}


def ex_2_3(res):
    b, r = res[-1]
    boolq = next((o["bool"] for o in walk(b.get("query", {})) if isinstance(o, dict) and "bool" in o), {})
    return {"total": total(r), "first_id": (ids(r) or [None])[0],
            "range_in_filter": has_key(boolq.get("filter", []), "range"),
            "match_in_must": has_key(boolq.get("must", []), "match")}


def ex_2_5(res):
    b, r = res[-1]
    hits = r.get("hits", {}).get("hits", [])
    d = hits[0].get("sort", [None])[0] if hits and hits[0].get("sort") else None
    return {"total": total(r), "ids": ids(r, 5), "first_distance_m": round(d) if isinstance(d, (int, float)) else None}


def ex_2_6(res):
    b, r = res[-1]
    return {"id": r.get("_id"), "matched": r.get("matched")}


def ex_4_1(res):
    out = {}
    for _, r in res:
        for bl in bucket_lists(r):
            for bk in bl:
                key = bk.get("key_as_string", bk.get("key"))
                if key in ("unknown_station", "negative_value", "over_capacity"):
                    out[key] = bk["doc_count"]
                elif key in ("true", "false"):
                    out["valid_" + key] = bk["doc_count"]
    return out


def ex_4_2(res):
    for _, r in res:
        for bl in bucket_lists(r):
            if bl and isinstance(bl[0].get("key"), (int, float)) and bl[0]["key"] > 10 ** 12:
                vals = {bk["key"]: first_value(bk) for bk in bl}
                h0, h10 = vals.get(PARIS_MIDNIGHT_16), vals.get(PARIS_MIDNIGHT_16 + 10 * 3600 * 1000)
                return {"buckets": len(bl), "h00": round(h0, 3) if h0 is not None else None,
                        "h10": round(h10, 3) if h10 is not None else None}
    return {}


def ex_4_3(res):
    for _, r in res:
        for bl in bucket_lists(r):
            if bl and isinstance(bl[0].get("key"), str):
                top = [(bk["key"], first_value(bk)) for bk in bl[:5]]
                return {"first": top[0][0], "top4_set": sorted(k for k, _ in top[:4]),
                        "first_share": round(top[0][1], 3) if top[0][1] is not None else None}
    return {}


def ex_4_4(res):
    out = {}
    for _, r in res:
        for o in walk(r.get("aggregations", {})):
            if isinstance(o, dict) and isinstance(o.get("values"), dict):
                v = o["values"]
                for p in ("5", "50", "95"):
                    x = v.get(p + ".0", v.get(p))
                    if isinstance(x, (int, float)):
                        out["p" + p] = round(x, 3)
            elif isinstance(o, dict) and set(o) == {"value"} and isinstance(o["value"], int):
                out["stations"] = o["value"]
    return out


def ex_4_5a(res):
    b, r = res[-1]
    names, shares = col_of(r, is_name), col_of(r, is_share)
    return {"first": names[0] if names else None, "top4_set": sorted(names[:4]),
            "first_share": round(shares[0], 3) if shares else None}


def ex_4_5b(res):
    b, r = res[-1]
    hours = col_of(r, lambda t, v: t in ("integer", "long") and all(0 <= x <= 23 for x in v if x is not None))
    shares = col_of(r, is_share)
    return {"first_hour": hours[0] if hours else None, "first_share": round(shares[0], 4) if shares else None}


def ex_4_5c(res):
    b, r = res[-1]
    names = col_of(r, is_name)
    recs = col_of(r, lambda t, v: t in ("long", "integer") and all(isinstance(x, int) and x > 23 for x in v))
    return {"names_set": sorted(n for n in names if n), "records": sorted(set(recs))}


def ex_6_4(res):
    b, r = res[-1]
    hl = any("highlight" in h for h in r.get("hits", {}).get("hits", []))
    facet = any(bl and all(isinstance(x.get("key"), str) for x in bl) for bl in bucket_lists(r))
    return {"multi_match": has_key(b.get("query", {}), "multi_match"), "filter": has_key(b.get("query", {}), "filter"),
            "highlight_shown": hl, "category_facet": facet}


def ex_top(k):
    def f(res):
        b, r = res[-1]
        if "columns" in r:
            return {"top": [x for x in col_of(r, lambda t, v: all(isinstance(s, str) and re.fullmatch(r"T\d{3}", s)
                                                                for s in v))][:k]}
        return {"top": ids(r, k)}
    return f


QUERY_STEPS = {   # id: (episode, what, extractor, hint when wrong)
    "2.1a": ("2", 'match "republique" on name.std', ex_hits, "name.std uses the standard analyzer: no accent folding"),
    "2.1b": ("2", 'match "republique" on name', ex_hits, "name uses name_folded (asciifolding): check the 1.3 mapping"),
    "2.2": ("2", "the URI search name:gare in the Query DSL", ex_hits, "a `match` query on `name` with the text gare"),
    "2.3": ("2", "gare + at least 40 docks, biggest first", ex_2_3,
            "match in `must`, range on capacity (gte 40) in `filter`, sort capacity desc"),
    "2.4a": ("2", "term on name", ex_hits, "`term` on the analysed field `name` with the full name"),
    "2.4b": ("2", "term on name.keyword", ex_hits, "`term` on `name.keyword` with the exact name"),
    "2.5": ("2", "5 nearest stations to Notre-Dame within 500 m", ex_2_5,
            "geo_distance filter 500m + _geo_distance sort asc, unit m, size 5"),
    "2.6": ("2", "_explain of station 1063984816 for gare nord", ex_2_6,
            "GET velib-stations/_explain/1063984816 with a match on name"),
    "4.1": ("4", "records per quality flag and per is_valid", ex_4_1,
            "two `terms` aggregations (quality_flags, is_valid), size 0; is the pipeline of Episode 3 right?"),
    "4.2": ("4", "average fill rate per hour, Paris time, Monday 16/11", ex_4_2,
            "filter is_valid + is_renting + the Paris day; date_histogram 1h with time_zone Europe/Paris + avg"),
    "4.3": ("4", "top 5 stations most often empty", ex_4_3,
            "filter is_valid + is_renting; terms size 500 -> filter (0 bikes) + bucket_script + bucket_sort desc"),
    "4.4": ("4", "percentiles 5/50/95 of fill_rate + distinct stations", ex_4_4,
            "query is_valid true; percentiles percents [5, 50, 95] + cardinality of station_id"),
    "4.5a": ("4", "ES|QL top 5 empty share (TO_DOUBLE)", ex_4_5a,
             "WHERE is_valid AND is_renting; TO_DOUBLE(empty_polls) / polls; SORT desc; LIMIT 5"),
    "4.5b": ("4", "ES|QL emptiest hour of the day in Paris", ex_4_5b,
             'DATE_EXTRACT("hour_of_day", @timestamp) and "time_zone": "Europe/Paris" in the request body'),
    "4.5c": ("4", "ES|QL LOOKUP JOIN of the unknown stations", ex_4_5c,
             'WHERE "unknown_station" == quality_flags | STATS ... BY station_id | LOOKUP JOIN velib-station-lookup'),
    "6.2a": ("6", '"batteries drained" on text', ex_hits_ids, "a `match` on the field `text` (standard analyzer)"),
    "6.2b": ("6", '"batteries drained" on text.en', ex_hits_ids, "a `match` on `text.en` (english analyzer)"),
    "6.3a": ("6", '"vélos bloqués" (operator and) on text', ex_hits_ids_and, 'match with "operator": "and" on `text`'),
    "6.3b": ("6", '"vélos bloqués" (operator and) on text.fr', ex_hits_ids_and,
             'match with "operator": "and" on `text.fr`'),
    "6.4": ("6", "multi_match + filter + highlight + facets in one request", ex_6_4,
            "bool: must multi_match (most_fields, 3 fields) + filter term station_id; highlight; aggs terms category"),
    "A.4a": ("A", "BM25 multi_match, top 3", ex_top(3), "multi_match on text, text.en, text.fr"),
    "A.4b": ("A", "semantic query, top 3", ex_top(3), "`semantic` query on text_semantic"),
    "A.4c": ("A", "RRF retriever, top 3", ex_top(3), "rrf retriever of the two, rank_window_size 50, rank_constant 60"),
    "A.5": ("A", "semantic search in ES|QL, top 5", ex_top(5), "MATCH(text_semantic, ...) AND category != \"app_issue\""),
}


TOLERANCE = {"p5": 0.01, "p50": 0.005, "p95": 0.005}   # percentiles = TDigest estimates: the 5th moves 0.003-0.008


def same(got, exp, tol=None) -> bool:
    if isinstance(exp, float) and isinstance(got, (int, float)):
        return abs(got - exp) <= (tol if tol is not None else max(0.0015, 0.01 * abs(exp)))
    if isinstance(exp, list) and isinstance(got, list):
        return len(got) == len(exp) and all(same(g, e) for g, e in zip(got, exp))
    return got == exp


def show(v):
    return f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else json.dumps(v, ensure_ascii=False)


def check_query(c, step, secs, cps):
    ep, what, fn, hint = QUERY_STEPS[step]
    exp = cps.get(step)
    if exp is None:
        return False, what, "no reference value in student/checkpoints.json (ask the teacher)"
    res, problem = run_section(c, secs.get(step, []))
    if problem == "not done yet":
        return False, what, f"not done yet: write it under `### {step}` in the Console, then Export requests"
    if problem:
        return False, what, problem
    got = fn(res)
    for k, e in exp.items():
        if k.startswith("_"):
            continue
        if not same(got.get(k), e, TOLERANCE.get(k)):
            return False, what, f"{k}: got {show(got.get(k))}, expected {show(e)} · hint: {hint}"
    return True, what, ""


# ------------------------------------------------------------------------------- cluster checks
def mapping_of(c, index):
    st, m = c.get(f"{index}/_mapping")
    if st != 200:
        return None
    return next(iter(m.values()))["mappings"]


def count(c, index):
    st, r = c.get(f"{index}/_count")
    return r.get("count") if st == 200 else None


def prop(m, dotted):
    cur = m
    for part in dotted.split("."):
        cur = (cur.get("properties") or cur.get("fields") or {}).get(part) if cur else None
    return cur or {}


def need_index(c, index, what):
    st, _ = c.get(index)
    return None if st == 200 else f"{index} does not exist yet ({what})"


def c_1_3a(c):
    p = need_index(c, "velib-stations", "1.3")
    if p:
        return p
    st, s = c.get("velib-stations/_settings")
    idx = next(iter(s.values()))["settings"]["index"]
    if idx.get("number_of_shards") != "1" or idx.get("number_of_replicas") != "0":
        return f"shards {idx.get('number_of_shards')}, replicas {idx.get('number_of_replicas')}: want 1 and 0 " \
               "(DELETE velib-stations, fix the settings, PUT it again, reload)"
    st, h = c.get("_cluster/health/velib-stations")
    return None if h.get("status") == "green" else f"index health {h.get('status')}: number_of_replicas must be 0"


def c_1_3b(c):
    p = need_index(c, "velib-stations", "1.3")
    if p:
        return p
    st, r = c.call("POST", "velib-stations/_analyze", {"analyzer": "name_folded", "text": "L'Hôpital - République"})
    if st != 200:
        return "no analyzer `name_folded` in the index settings"
    toks = [t["token"] for t in r["tokens"]]
    return None if toks == ["hopital", "republique"] else \
        f"name_folded gives {toks} for \"L'Hôpital - République\": want ['hopital', 'republique'] " \
        "(standard tokenizer + fr_elision + lowercase + asciifolding, in that order)"


def c_1_3c(c):
    m = mapping_of(c, "velib-stations")
    if m is None:
        return "velib-stations does not exist yet (1.3)"
    probs = []
    if m.get("dynamic") != "strict":
        probs.append('"dynamic": "strict" missing')
    name = prop(m, "name")
    if name.get("type") != "text" or name.get("analyzer") != "name_folded":
        probs.append("name must be text with analyzer name_folded")
    if name.get("fields", {}).get("std", {}).get("type") != "text":
        probs.append("sub-field name.std (text, standard) missing")
    if name.get("fields", {}).get("keyword", {}).get("type") != "keyword":
        probs.append("sub-field name.keyword (keyword) missing")
    for f, t in (("station_id", "keyword"), ("station_code", "keyword"), ("rental_methods", "keyword"),
                 ("capacity", "integer"), ("location", "geo_point")):
        if prop(m, f).get("type") != t:
            probs.append(f"{f} must be {t} (is {prop(m, f).get('type')})")
    return "; ".join(probs) or None


def c_1_5(c):
    n = count(c, "velib-stations")
    if n is None:
        return "velib-stations does not exist yet (1.3, then 1.5)"
    return None if n == 1526 else f"velib-stations has {n} documents, want 1 526: python student/load_data.py stations"


def c_3_1(c):
    m = mapping_of(c, "velib-station-ref")
    if m is None:
        return "velib-station-ref does not exist yet (3.1)"
    if m.get("dynamic") != "strict":
        return '"dynamic": "strict" missing'
    for f, t in (("station_id", "keyword"), ("location", "geo_point"), ("capacity", "integer")):
        if prop(m, f).get("type") != t:
            return f"{f} must be {t}"
    n = count(c, "velib-station-ref")
    return None if n == 198 else f"{n} documents, want 198: python student/load_data.py station-ref"


def c_3_2(c):
    st, r = c.get("_enrich/policy/velib-station-ref-policy")
    pol = r.get("policies", [])
    if st != 200 or not pol:
        return "no enrich policy velib-station-ref-policy yet (3.2)"
    m = pol[0]["config"].get("match")
    if not m:
        return "the policy must be of type `match`"
    if m.get("match_field") != "station_id" or not {"name", "location", "capacity"} <= set(m.get("enrich_fields", [])):
        return "match_field station_id, enrich_fields name, location, capacity"
    st, r = c.get(".enrich-velib-station-ref-policy-*/_count?expand_wildcards=all")
    return None if st == 200 and r.get("count") == 198 else \
        "policy not executed yet: POST _enrich/policy/velib-station-ref-policy/_execute"


SIM_DOCS = [
    {"_source": {"station_id": 1063984816, "num_bikes_available": 5, "numBikesAvailable": 5,
                 "num_bikes_available_types": [{"mechanical": 3}, {"ebike": 2}], "num_docks_available": 12,
                 "numDocksAvailable": 12, "is_installed": 1, "is_returning": 1, "is_renting": 1,
                 "last_reported": 1794812322, "stationCode": "10041", "station_opening_hours": None,
                 "poll_ts": 1794812415, "poll_file": "station_status_20261116T080000.json"}},
    {"_source": {"station_id": 102343591, "num_bikes_available": -1,
                 "num_bikes_available_types": [{"mechanical": 0}, {"ebike": 0}], "num_docks_available": 20,
                 "is_installed": 1, "is_returning": 1, "is_renting": 0, "last_reported": 1794812322,
                 "poll_ts": 1794812415, "poll_file": "check.json"}},
]


def simulate(c):
    if c.get("_ingest/pipeline/velib-status-clean")[0] == 404:
        return None, "no pipeline velib-status-clean yet (3.3)"
    st, r = c.call("POST", "_ingest/pipeline/velib-status-clean/_simulate", {"docs": SIM_DOCS})
    if st == 404:
        return None, "no pipeline velib-status-clean yet (3.3)"
    if st != 200:
        return None, f"_simulate failed: HTTP {st}"
    return [d.get("doc", {}).get("_source", {}) for d in r["docs"]], None


def c_3_3a(c):
    docs, p = simulate(c)
    if p:
        return p
    d = docs[0]
    if "error" in d:
        return f"the pipeline failed: {str(d['error'].get('message'))[:150]}"
    probs = []
    if "@timestamp" not in d or "poll_ts" in d:
        probs.append("date: poll_ts -> @timestamp, then remove poll_ts")
    if d.get("bikes_mechanical") != 3 or d.get("bikes_ebike") != 2 or "num_bikes_available_types" in d:
        probs.append("the given flatten script (bikes_mechanical / bikes_ebike)")
    if d.get("is_renting") is not True:
        probs.append("is_renting must become true (boolean)")
    if d.get("station_code") != "10041" or "numBikesAvailable" in d:
        probs.append("rename stationCode -> station_code; remove the camelCase duplicates")
    if not (d.get("station") or {}).get("name"):
        probs.append("enrich: target_field station (is the policy executed?)")
    fr = d.get("fill_rate")
    if not isinstance(fr, float) or abs(fr - 5 / 17) > 0.001:
        probs.append(f"fill_rate = bikes / (bikes + docks) as a double ≈ 0.294 (got {fr})")
    if d.get("is_valid") is not True or d.get("quality_flags") not in ([],):
        probs.append("a normal record: quality_flags [] and is_valid true")
    return "; ".join(probs) or None


def c_3_3b(c):
    docs, p = simulate(c)
    if p:
        return p
    d = docs[1]
    if d.get("quality_flags") != ["negative_value", "unknown_station"] or d.get("is_valid") is not False:
        return f"broken record of station 102343591: quality_flags {d.get('quality_flags')}, is_valid " \
               f"{d.get('is_valid')}; want ['negative_value', 'unknown_station'] and false (the 2nd script)"
    return None


def c_3_5(c):
    st, r = c.get("_ilm/policy/velib-status-ilm")
    if st != 200:
        return "no ILM policy velib-status-ilm yet (3.5)"
    ph = r["velib-status-ilm"]["policy"]["phases"]
    ro = ph.get("hot", {}).get("actions", {}).get("rollover", {})
    probs = []
    if ro.get("max_age") != "7d" or ro.get("max_primary_shard_size") != "10gb":
        probs.append("hot: rollover max_age 7d, max_primary_shard_size 10gb")
    if ph.get("delete", {}).get("min_age") != "90d" or "delete" not in ph.get("delete", {}).get("actions", {}):
        probs.append("delete phase: min_age 90d with a delete action")
    return "; ".join(probs) or None


def c_3_6(c):
    st, r = c.get("_index_template/velib-status")
    if st != 200:
        return "no index template velib-status yet (3.6)"
    t = r["index_templates"][0]["index_template"]
    s = t.get("template", {}).get("settings", {}).get("index", {})
    m = t.get("template", {}).get("mappings", {})
    probs = []
    if "data_stream" not in t:
        probs.append('"data_stream": {} missing')
    if "velib-status*" not in t.get("index_patterns", []):
        probs.append("index_patterns velib-status*")
    if s.get("default_pipeline") != "velib-status-clean":
        probs.append("index.default_pipeline velib-status-clean")
    if s.get("lifecycle", {}).get("name") != "velib-status-ilm":
        probs.append("index.lifecycle.name velib-status-ilm")
    if str(s.get("number_of_replicas")) != "0":
        probs.append("number_of_replicas 0")
    if m.get("dynamic") != "strict":
        probs.append('mapping "dynamic": "strict"')
    for f, ty in (("@timestamp", "date"), ("station_id", "keyword"), ("fill_rate", "float"),
                  ("quality_flags", "keyword"), ("is_valid", "boolean"), ("station.location", "geo_point")):
        if prop(m, f).get("type") != ty:
            probs.append(f"{f}: {ty}")
    return "; ".join(probs) or None


def c_3_7a(c):
    st, r = c.get("_data_stream/velib-status")
    if st != 200:
        st2, _ = c.get("velib-status")
        return ("velib-status is a plain index, not a data stream: delete it, create the template (3.6) first, reload"
                if st2 == 200 else "no data stream velib-status yet: python student/load_data.py status")
    n = count(c, "velib-status")
    return None if n == 111600 else f"velib-status has {n} documents, want 111 600 (python student/load_data.py status)"


def c_3_7b(c):
    st, r = c.call("POST", "velib-status/_search", {"size": 1, "query": {"term": {"station_id": "1063984816"}},
                                                    "sort": [{"@timestamp": "asc"}]})
    hits = r.get("hits", {}).get("hits", []) if st == 200 else []
    if not hits:
        return "no document of station 1063984816 in velib-status yet"
    d = hits[0]["_source"]
    if "error" in d:
        return f"the stored document has error.message: {str(d['error'])[:150]}"
    if not (d.get("station") or {}).get("name") or "fill_rate" not in d or d.get("is_valid") is not True:
        return "stored documents are not enriched / flagged: was default_pipeline set before the load?"
    return None


def c_4_lookup(c):
    st, s = c.get("velib-station-lookup/_settings")
    if st != 200:
        return "no index velib-station-lookup yet (4.5c)"
    mode = next(iter(s.values()))["settings"]["index"].get("mode")
    if mode != "lookup":
        return f'index.mode is {mode}: it must be "lookup" (set at creation: delete and recreate)'
    n = count(c, "velib-station-lookup")
    return None if n == 1526 else f"{n} documents, want 1 526: _reindex from velib-stations"


def saved(c, type_, per_page=100):
    st, r = c.get(f"api/saved_objects/_find?type={type_}&per_page={per_page}", kibana=True)
    return r.get("saved_objects", []) if st == 200 else None


def c_5_1a(c):
    st, r = c.get("api/data_views", kibana=True)
    if st != 200:
        return f"Kibana does not answer (HTTP {st})"
    for dv in r.get("data_view", []):
        if dv.get("title") == "velib-status":
            st, full = c.get(f"api/data_views/data_view/{dv['id']}", kibana=True)
            if full.get("data_view", {}).get("timeFieldName") == "@timestamp":
                return None
    return "no data view on velib-status with time field @timestamp yet (Stack Management > Data views)"


def c_5_1b(c):
    objs = (saved(c, "lens") or []) + (saved(c, "dashboard") or [])
    ship = shipped_objects()
    own = [o for o in objs if o["id"] not in ship]
    return None if own else "no dashboard or Lens visualization of your own saved yet (Dashboards > Create > Lens, then Save)"


def shipped_objects():
    p = LAB / "kibana" / "velib-dashboard.ndjson"
    objs = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]
    return {o["id"]: o for o in objs if "id" in o}


def c_5_2(c):
    st, d = c.get("api/saved_objects/dashboard/velib-network-dashboard", kibana=True)
    if st != 200:
        return "the shipped dashboard is not imported yet: python tools/kibana_dashboard.py check (or Saved objects > Import)"
    refs = [{"type": r["type"], "id": r["id"]} for r in d.get("references", [])]
    st, r = c.call("POST", "api/saved_objects/_bulk_get", refs, kibana=True)
    missing = [o["id"] for o in r.get("saved_objects", []) if o.get("error")]
    return None if st == 200 and not missing else f"the dashboard points to missing objects: {missing}"


def c_5_3(c):
    st, d = c.get("api/saved_objects/dashboard/velib-network-dashboard", kibana=True)
    if st != 200:
        return "import the shipped dashboard first (5.2)"
    ship = shipped_objects()
    if d["attributes"].get("panelsJSON") != ship["velib-network-dashboard"]["attributes"].get("panelsJSON"):
        return None
    for o in saved(c, "lens") or []:
        s = ship.get(o["id"])
        if s and o["attributes"].get("state") != s["attributes"].get("state"):
            return None
    return "no panel of the shipped dashboard was changed yet (edit one panel, Save the dashboard)"


def c_6_1(c):
    m = mapping_of(c, "velib-tickets")
    if m is None:
        return "velib-tickets does not exist yet (6.1)"
    probs = []
    for f in ("title", "body"):
        ct = prop(m, f).get("copy_to")
        if "text" not in (ct if isinstance(ct, list) else [ct]):
            probs.append(f'{f}: "copy_to": "text"')
    t = prop(m, "text")
    if t.get("type") != "text" or t.get("fields", {}).get("en", {}).get("analyzer") != "english" \
            or t.get("fields", {}).get("fr", {}).get("analyzer") != "french":
        probs.append("text (standard) with sub-fields text.en (english) and text.fr (french)")
    for f in ("ticket_id", "station_id", "lang", "category"):
        if prop(m, f).get("type") != "keyword":
            probs.append(f"{f}: keyword")
    if prop(m, "created_at").get("type") != "date":
        probs.append("created_at: date")
    n = count(c, "velib-tickets")
    if n != 64:
        probs.append(f"{n} documents, want 64 (python student/load_data.py tickets)")
    return "; ".join(probs) or None


def c_a_2(c):
    st, r = c.get("_inference/text_embedding/lab-e5-small")
    if st != 200:
        return "no inference endpoint text_embedding/lab-e5-small yet (A.2)"
    ep = r["endpoints"][0]
    ss = ep.get("service_settings", {})
    if ep.get("service") != "elasticsearch" or ss.get("model_id") != ".multilingual-e5-small":
        return "service elasticsearch, model_id .multilingual-e5-small"
    if ss.get("num_allocations") != 1 or ss.get("num_threads") != 1 or ss.get("adaptive_allocations"):
        return "fixed size: num_allocations 1, num_threads 1 (no adaptive allocations)"
    return None


def c_a_3(c):
    m = mapping_of(c, "velib-tickets-sem")
    if m is None:
        return "velib-tickets-sem does not exist yet (A.3)"
    ts = prop(m, "text_semantic")
    if ts.get("type") != "semantic_text" or ts.get("inference_id") != "lab-e5-small":
        return 'text_semantic: { "type": "semantic_text", "inference_id": "lab-e5-small" }'
    n = count(c, "velib-tickets-sem")
    return None if n == 64 else f"{n} documents, want 64: python student/load_data.py tickets --index velib-tickets-sem"


def run_eval(args, timeout=600):
    p = LAB / "advanced" / "eval_relevance.py"
    try:
        r = subprocess.run([sys.executable, "-I", str(p), *args], cwd=LAB, capture_output=True, text=True,
                           timeout=timeout)
        return r.returncode, r.stdout + r.stderr
    except subprocess.TimeoutExpired:
        return 1, "timeout"


def c_b_1(c):
    code, out = run_eval(["--self-test"])
    if code == 0 and "self-test OK" in out:
        return None
    last = [l for l in out.strip().splitlines() if l.strip()][-1:] or ["?"]
    return f"python advanced/eval_relevance.py --self-test does not pass yet: {last[0][:150]}"


def c_b_2(c):
    code, out = run_eval([])
    vals = {}
    for line in out.splitlines():
        m = re.match(r"^\s*(hybrid_rrf|client_rrf)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)", line)
        if m:
            vals[m.group(1)] = tuple(float(x) for x in m.groups()[1:])
    if "client_rrf" not in vals or "hybrid_rrf" not in vals:
        return "python advanced/eval_relevance.py does not print both hybrid_rrf and client_rrf yet"
    return None if vals["client_rrf"] == vals["hybrid_rrf"] else \
        f"client_rrf {vals['client_rrf']} differs from hybrid_rrf {vals['hybrid_rrf']}: Σ 1 / (60 + rank), rank from 1"


def c_c_2(c):
    st, r = c.get("api/agent_builder/tools/velib.station_emptiness", kibana=True)
    if st != 200:
        return "no tool velib.station_emptiness yet (C.2)"
    t = r.get("type")
    p = r.get("configuration", {}).get("params", {}).get("pattern", {})
    if t != "esql" or p.get("type") != "string":
        return "an esql tool with a parameter `pattern` of type string"
    return None if "?pattern" in r["configuration"].get("query", "") else "the query must use ?pattern"


def c_c_3(c):
    st, r = c.call("POST", "api/agent_builder/tools/_execute",
                   {"tool_id": "velib.station_emptiness", "tool_params": {"pattern": "*Gare*"}}, kibana=True)
    if st != 200:
        return f"the tool cannot run yet (HTTP {st})"
    names = [v for o in walk(r) if isinstance(o, list) for v in o if isinstance(v, str) and v.startswith("Gare")]
    return None if names and names[0] == "Gare - Aristide Briand" else \
        f"first station {names[:1]}, want Gare - Aristide Briand (share of polls with 0 bikes, desc)"


def c_c_6(c):
    st, r = c.get("_security/api_key?active_only=true&owner=true")
    if st != 200:
        return f"cannot list your API keys (HTTP {st})"
    for k in r.get("api_keys", []):
        rd = k.get("role_descriptors") or {}
        for role in rd.values():
            idx = role.get("indices", [])
            apps = role.get("applications", [])
            names = {n for i in idx for n in i.get("names", [])}
            privs = {p for i in idx for p in i.get("privileges", [])}
            app_privs = {p for a in apps for p in a.get("privileges", [])}
            if names and names <= {"velib-*", "velib-status", "velib-tickets", "velib-tickets-sem", "velib-stations"} \
                    and privs <= {"read", "view_index_metadata"} and "feature_agentBuilder.read" in app_privs \
                    and k.get("expiration"):
                return None
    return "no active API key yet with only read + view_index_metadata on velib-*, feature_agentBuilder.read, " \
           "and an expiration (C.6)"


CLUSTER_STEPS = {   # id: (episode, what, function)
    "1.3a": ("1", "velib-stations: 1 shard, 0 replicas, green", c_1_3a),
    "1.3b": ("1", "analyzer name_folded (elision, lowercase, asciifolding)", c_1_3b),
    "1.3c": ("1", "mapping: strict, name + name.std + name.keyword, types", c_1_3c),
    "1.5": ("1", "1 526 stations loaded", c_1_5),
    "3.1": ("3", "velib-station-ref: strict mapping, 198 documents", c_3_1),
    "3.2": ("3", "enrich policy velib-station-ref-policy, executed", c_3_2),
    "3.3a": ("3", "pipeline velib-status-clean on a normal record", c_3_3a),
    "3.3b": ("3", "pipeline velib-status-clean on a broken record", c_3_3b),
    "3.5": ("3", "ILM policy velib-status-ilm", c_3_5),
    "3.6": ("3", "index template velib-status (data stream, pipeline, ILM, strict)", c_3_6),
    "3.7a": ("3", "data stream velib-status with 111 600 documents", c_3_7a),
    "3.7b": ("3", "stored documents are cleaned and enriched", c_3_7b),
    "4.5c-index": ("4", "lookup index velib-station-lookup", c_4_lookup),
    "5.1a": ("5", "data view velib-status, time field @timestamp", c_5_1a),
    "5.1b": ("5", "a dashboard or Lens of your own, saved", c_5_1b),
    "5.2": ("5", "shipped dashboard imported, every reference resolves", c_5_2),
    "5.3": ("5", "one panel of the shipped dashboard edited and saved", c_5_3),
    "6.1": ("6", "velib-tickets: copy_to text, text.en / text.fr, 64 tickets", c_6_1),
    "A.2": ("A", "inference endpoint lab-e5-small, fixed size", c_a_2),
    "A.3": ("A", "velib-tickets-sem with semantic_text, 64 tickets", c_a_3),
    "B.1": ("B", "the 5 metric TODOs pass --self-test", c_b_1),
    "B.2": ("B", "your client_rrf equals the server's hybrid_rrf", c_b_2),
    "C.2": ("C", "esql tool velib.station_emptiness with a typed parameter", c_c_2),
    "C.3": ("C", "the tool answers *Gare* with Gare - Aristide Briand first", c_c_3),
    "C.6": ("C", "least-privilege API key (velib-* read, Agent Builder read, expiry)", c_c_6),
}
ORDER = {  # display order per episode
    "1": ["1.3a", "1.3b", "1.3c", "1.5"],
    "2": ["2.1a", "2.1b", "2.2", "2.3", "2.4a", "2.4b", "2.5", "2.6"],
    "3": ["3.1", "3.2", "3.3a", "3.3b", "3.5", "3.6", "3.7a", "3.7b"],
    "4": ["4.1", "4.2", "4.3", "4.4", "4.5a", "4.5b", "4.5c-index", "4.5c"],
    "5": ["5.1a", "5.1b", "5.2", "5.3"],
    "6": ["6.1", "6.2a", "6.2b", "6.3a", "6.3b", "6.4"],
    "A": ["A.2", "A.3", "A.4a", "A.4b", "A.4c", "A.5"],
    "B": ["B.1", "B.2"],
    "C": ["C.2", "C.3", "C.6"],
}
# What an episode needs from the previous ones: (test, message)
PREREQ = {
    "2": (lambda c: count(c, "velib-stations") == 1526, "velib-stations is not ready (Episode 1: 1.3 and 1.5)"),
    "4": (lambda c: count(c, "velib-status") == 111600 and count(c, "velib-stations") == 1526,
          "velib-status is not loaded (Episode 3) or velib-stations is missing (Episode 1)"),
    "5": (lambda c: count(c, "velib-status") == 111600, "velib-status is not loaded (Episode 3)"),
    "6": (lambda c: count(c, "velib-tickets") == 64, "velib-tickets is not ready (6.1)"),
    "A": (lambda c: count(c, "velib-tickets-sem") == 64, "velib-tickets-sem is not ready (A.3)"),
    "C": (lambda c: count(c, "velib-status") == 111600, "velib-status is not loaded (core lab, Part 0: tools/verify_lab.py)"),
}


def run_episode(c, ep, secs, cps) -> tuple[int, int]:
    print(f"\nEpisode {ep}: {TITLES[ep]}" if ep.isdigit() else f"\nPart {ep}: {TITLES[ep]}")
    pre = PREREQ.get(ep)
    if pre and not pre[0](c):
        print(f"  >>> {pre[1]}.")
        if ep in "2345":
            print(f"      `python student/catchup.py {ep}` builds what Episode {ep} needs (it asks before replacing "
                  "anything). Or finish the previous episodes first.")
    done = 0
    data_ready = not pre or pre[0](c)
    for step in ORDER[ep]:
        if step in QUERY_STEPS and not data_ready:
            what = QUERY_STEPS[step][1]
            ok, msg = False, f"cannot check your request: {pre[1]}"
        elif step in CLUSTER_STEPS:
            _, what, fn = CLUSTER_STEPS[step]
            try:
                problem = fn(c)
            except Exception as e:  # a check must never crash the others
                problem = f"could not check ({type(e).__name__}: {str(e)[:100]})"
            ok, msg = problem is None, problem or ""
        else:
            ok, what, msg = check_query(c, step, secs, cps)
        done += ok
        sid = step.replace("-index", "")
        print(f"  {OK if ok else KO} {sid:<5} {what}" + ("" if ok else f"\n          → {msg}"))
    if ep in WRITTEN:
        print(f"  ✎ Written questions (not machine-checked): {WRITTEN[ep]} → "
              + ("advanced/ANSWERS.md" if ep in "ABC" else "student/ANSWERS.md") + ", after you tried")
    n = len(ORDER[ep])
    label = f"Episode {ep}" if ep.isdigit() else f"Part {ep}"
    print(f"{label}: {done} / {n} steps done ({round(100 * done / n)}%)")
    return done, n


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("episodes", nargs="*", help="1-6 (core lab) or A B C (advanced); default: 1 to 6")
    ap.add_argument("--advanced", action="store_true", help="parts A, B and C of the advanced lab")
    ap.add_argument("--queries", default=None, help="your requests (default: the newest of student/my_queries.es "
                    "and ~/Downloads/console_export*.txt)")
    a = ap.parse_args()
    eps = [e.upper() for e in a.episodes] or (["A", "B", "C"] if a.advanced else list("123456"))
    bad = [e for e in eps if e not in ORDER]
    if bad:
        ap.error(f"unknown episode {bad}: use 1 2 3 4 5 6 A B C")
    try:
        c = Cluster()
    except SystemExit:
        print("Not started yet: there is no compose/.env and no ES_URL. Follow SETUP.md "
              "(cd compose && python make_env.py && docker compose up -d), then python tools/check_env.py.")
        return 2
    st, root = c.get("")
    if st != 200:
        print(f"Elasticsearch does not answer at {c.s['es_url']} (HTTP {st}). Start the stack: "
              "cd compose && docker compose up -d (1-2 min), then python tools/check_env.py.")
        return 2
    cps = json.loads(CHECKPOINTS.read_text(encoding="utf-8")) if CHECKPOINTS.exists() else {}
    qpath, qlines = pick_queries(a.queries)
    if any(s in QUERY_STEPS for e in eps for s in ORDER[e]):
        print("\n".join(qlines))
    secs = sections(qpath)
    total_done = total_n = 0
    for ep in eps:
        d, n = run_episode(c, ep, secs, cps)
        total_done += d
        total_n += n
    if len(eps) > 1:
        print(f"\n{'Advanced lab' if set(eps) <= set('ABC') else 'Lab'}: {total_done} / {total_n} steps done "
              f"({round(100 * total_done / total_n)}%)")
    kb = c.s["kibana_url"].replace("127.0.0.1", "localhost")
    print(f"Kibana Dev Tools: {kb}/app/dev_tools#/console")
    return 0


if __name__ == "__main__":
    sys.exit(main())
