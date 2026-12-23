#!/usr/bin/env python3
"""Your progress in Lab 3 (JDBC, DAO, Spring Boot + JPA, pool): your database, your REST API, your short answers.

Usage (from the jdbc-lab folder):
    python3 tools/check.py              # everything
    python3 tools/check.py 3            # Part III only (your Spring app must be running: ./mvnw spring-boot:run)
    python3 tools/check.py --api http://localhost:9090 --compose "docker compose"

Read-only: SELECTs on the database (inside a READ ONLY transaction) and GET requests on your API; it never writes.
Your Java code itself is checked by running it (each exercise says what you should see) and by the oral check;
this script checks what can be seen from outside: the data, the API, your answers in my_answers.py.
For each step: ✓ or ✗ with a hint, then "Part N: x / y checks right · …" and, on a new line,
"Part N: z% right · ✓ done | ✗ not done yet: …" (z = right checks only), the same for the overall bar. Python 3.8+ standard library only.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import shlex
import subprocess
import sys
import urllib.error
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass

# id -> (part, label, accepted answers as hashes {"num"|"text": [hash, ...]}, hint)
# fix-958 (#1564): hashes only, like the Lab 1-2 checker (fix-954): sha256 of "<id>|<kind>|<normalised answer>",
# first 16 hex digits. Rebuilt / checked from the teacher key by solutions/hash_answers.py (--write).
# A hash does not hide a multiple-choice key from a determined student (4 letters to try): it only keeps the
# key out of plain sight, since ANSWERS.md is graded material and ships only after the deadline.
KEY = {
    "E4a": (1, "the UNION injection", {"text": ["54a93d6a223145a7"]}, "run it: which names are printed?"),
    "E4b": (1, "rows changed by the -- injection", {"num": ["15faf94f888d19ef"]}, "-- comments out the rest of the query: which WHERE is left?"),
    "E6": (1, "a table name as `?`", {"text": ["64c72c709afeb372"]}, "value or identifier?"),
    "E7": (1, "the first UPDATE after a failure", {"text": ["980f07f3d546be3c"]}, "setAutoCommit(false) + rollback() in the catch"),
    "E8": (2, "what the DAO removes", {"text": ["1a36d714c98bc901"]}, "where is the SQL in Part I?"),
    "E11a": (2, "getInt on a NULL", {"num": ["9fc8b44ddf0bef27"]}, "print it for KING, then call rs.wasNull()"),
    "III2": (3, "JSON and getters", {"text": ["5335b5fce4234352"]}, "remove the getters and reload /employees"),
    "III3": (3, "status of a duplicate POST", {"num": ["27d34f7c7ffa98fc"]}, "send the curl twice and read the status line (-i)"),
    "III4a": (3, "tel after a PUT without tel", {"text": ["0e7e26767dd9665f"]}, "PUT, then SELECT tel in psql"),
    "III4b": (3, "POST with deptno 99", {"text": ["814bd87810e5c30c"]}, "try it: read the exception in the console of your app"),
    "IV1": (4, "why the pool is faster", {"text": ["2620bbd0c82c0290"]}, "count the physical connections in both runs"),
    "IV2": (4, "pool of 2 and the recursive find", {"text": ["e0da9c03d9f8ddfc"]}, "how many connections does one find(7369) hold at once?"),
}
TITLE = {0: "the database", 1: "JDBC", 2: "the DAO pattern", 3: "Spring Boot + JPA (your running API)",
         4: "connection pool"}


# --------------------------------------------------------------------------------------------------- database
def psql(compose, sql):
    args = shlex.split(compose) + ["exec", "-T", "db", "psql", "-U", "isep", "-d", "isep", "-X", "-q", "-At"]
    p = subprocess.run(args, input=f"BEGIN TRANSACTION READ ONLY;\n{sql};\nROLLBACK;\n", cwd=LAB,
                       capture_output=True, text=True, timeout=60)
    if p.returncode:
        raise RuntimeError((p.stderr.strip().splitlines() or ["error"])[-1])
    return [ln for ln in p.stdout.splitlines() if ln not in ("BEGIN", "ROLLBACK")]


def db_checks(compose):
    try:
        n = psql(compose, "SELECT count(*) FROM emp")[0]
    except Exception as exc:  # noqa: BLE001
        msg = f"database not reachable ({str(exc)[:100]}): docker compose up -d --wait in jdbc-lab/"
        return [("0.1", "EMP / DEPT loaded", False, msg), ("0.2", "KING without manager", False, msg),
                ("0.3", "data as loaded (Ex. 4, 5, 7 undone)", False, msg)]
    king = psql(compose, "SELECT count(*) FROM emp WHERE empno = 7839 AND mgr IS NULL")[0]
    spread = psql(compose, "SELECT string_agg(deptno || ':' || n, ' ' ORDER BY deptno) FROM "
                           "(SELECT deptno, count(*) n FROM emp WHERE empno IN (7369,7499,7521,7566,7654,7698,"
                           "7782,7788,7839,7844,7876,7900,7902,7934) GROUP BY deptno) t")[0]
    return [("0.1", "EMP / DEPT loaded", int(n) >= 14, f"emp has {n} rows, expected 14: see Setup step 2"),
            ("0.2", "KING without manager", king == "1", "KING (7839) must have mgr NULL (Lab 1, 1.6)"),
            ("0.3", "data as loaded (Ex. 4, 5, 7 undone)", spread == "10:3 20:5 30:6",
             f"departments of the 14 employees = {spread} (expected 10:3 20:5 30:6): an injection or a test moved "
             "people; reset: docker compose down -v && docker compose up -d --wait")]


# --------------------------------------------------------------------------------------------------- API
def get(api, path):
    try:
        with urllib.request.urlopen(api.rstrip("/") + path, timeout=10) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except (urllib.error.URLError, OSError) as e:
        return None, str(getattr(e, "reason", e))


def api_checks(api):
    st, body = get(api, "/?name=Bob%20Marley")
    if st is None:
        msg = f"your app does not answer on {api} ({body}): run TestjpaApplication (port 9090), then ask again"
        return [(i, lab, False, msg) for i, lab in
                (("III.1", "hello controller"), ("III.2", "GET /employees"), ("III.2b", "every column in the JSON"),
                 ("III.4", "GET /employees/7839"), ("III.4b", "404 for an unknown empno"),
                 ("III.3", "Swagger / OpenAPI"))]
    out = [("III.1", "hello controller", st == 200 and "Hello Bob Marley" in body,
            f"GET /?name=Bob%20Marley -> {st} {body[:60]!r}, expected 'Hello Bob Marley'")]
    st, body = get(api, "/employees")
    try:
        rows = json.loads(body) if st == 200 else []
    except ValueError:
        rows = []
    ok = isinstance(rows, list) and len(rows) >= 14 and all("empno" in r for r in rows)
    out.append(("III.2", "GET /employees", ok, f"GET /employees -> {st}, {len(rows) if isinstance(rows, list) else 0}"
                                                " employees: expected a JSON list of at least 14"))
    keys = set(rows[0]) if ok and rows else set()
    need = {"empno", "ename", "efirst", "job", "mgr", "hiredate", "sal", "comm", "tel", "deptno"}
    out.append(("III.2b", "every column in the JSON", need <= keys,
                f"missing in the JSON: {sorted(need - keys)}: put the getters back (Jackson uses them)"))
    st, body = get(api, "/employees/7839")
    try:
        king = json.loads(body).get("ename") if st == 200 else None
    except (ValueError, AttributeError):
        king = None
    out.append(("III.4", "GET /employees/7839", king == "KING", f"GET /employees/7839 -> {st}, expected 200 KING"))
    st, _ = get(api, "/employees/99999")
    out.append(("III.4b", "404 for an unknown empno", st == 404,
                f"GET /employees/99999 -> {st}, expected 404 (ResponseStatusException NOT_FOUND)"))
    st, body = get(api, "/v3/api-docs")
    try:
        oa = json.loads(body).get("openapi", "") if st == 200 else ""
    except (ValueError, AttributeError):
        oa = ""
    out.append(("III.3", "Swagger / OpenAPI", oa.startswith("3."),
                f"/v3/api-docs -> {st}: add the springdoc-openapi-starter-webmvc-ui dependency (III.1)"))
    return out


# --------------------------------------------------------------------------------------------------- answers
def load_answers():
    path = os.path.join(LAB, "my_answers.py")
    if not os.path.exists(path):
        return {}, "my_answers.py is missing (it comes with the lab)"
    try:
        # compiled from the source every run: no __pycache__, so an edit made in the same second
        # with the same file size is never hidden by stale bytecode (#1014)
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {})), None
    except Exception as exc:  # noqa: BLE001
        return {}, f"my_answers.py cannot be read ({type(exc).__name__}: {exc})"


def answer_canon(value, kind):
    """Normalised form of a short answer (same rule as relational_tps/labs-2027/tools/check.py): a number at
    6 decimals ("14", "14.0" = 14), a text trimmed, without quotes, brackets or a final dot, in lower case
    ("B", "b)", "'b'" = "b")."""
    if kind == "num":
        try:
            return f"{float(str(value).replace(',', '').replace(' ', '')):.6f}"
        except ValueError:
            return None
    return str(value).strip().strip("'\"").strip().strip("().").strip().lower()


def answer_hash(aid, value, kind):
    """sha256 of "<id>|<kind>|<normalised answer>", first 16 hex digits."""
    canon = answer_canon(value, kind)
    if canon is None:
        return None
    return hashlib.sha256(f"{aid}|{kind}|{canon}".encode()).hexdigest()[:16]


def same(aid, given, wanted):
    """wanted = {"num"|"text": [hash, ...]}: right when the hash of the answer is one of them."""
    return any(answer_hash(aid, given, kind) in hashes for kind, hashes in wanted.items())


def is_not_done(why):
    """A ✗ whose message says the step was not started counts as 'not done yet', not 'wrong'."""
    w = why.lower()
    return w.startswith(("not ", "no ")) or "not done yet" in w or "not reachable" in w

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
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("part", nargs="?", type=int, choices=sorted(TITLE))
    ap.add_argument("--api", default=os.environ.get("LAB3_API", "http://localhost:9090"))
    ap.add_argument("--compose", default=os.environ.get("LAB3_COMPOSE", "docker compose"))
    a = ap.parse_args()
    answers, err = load_answers()
    if err:
        print("!!", err)
    parts = [a.part] if a.part is not None else sorted(TITLE)
    done = total = bad_all = empty_all = 0
    for part in parts:
        print(f"\nPart {part}: {TITLE[part]}")
        rows = db_checks(a.compose) if part == 0 else api_checks(a.api) if part == 3 else []
        for qid, (p, label, wanted, hint) in KEY.items():
            if p != part:
                continue
            given = answers.get(qid)
            if given is None:
                rows.append((qid, label, False, "not answered yet: write it in my_answers.py"))
            else:
                rows.append((qid, label, same(qid, given, wanted), f"{given!r} is not right. Hint: {hint}"))
        ok = bad = empty = 0
        for cid, label, good, why in rows:
            print(f"  {'✓' if good else '✗'} {cid:<7} {label}" + ("  Well done" if good else f"  -> {why}"))
            ok += bool(good)
            if not good and is_not_done(why):
                empty += 1
            elif not good:
                bad += 1
        print(f"  Part {part}: {ok} / {len(rows)} checks right · {bad} wrong, {empty} not done yet")
        nxt = f"go to Part {part + 1}" if part + 1 in TITLE else "Lab 3 is finished"
        print("  " + verdict_line(f"Part {part}", ok, len(rows), bad, empty, 0, nxt))
        done, total, bad_all, empty_all = done + ok, total + len(rows), bad_all + bad, empty_all + empty
    pct = 100 * done // total if total else 0                    # right checks only; floor: 100 only when all right
    print(f"\nOverall: {done} / {total} checks right · {bad_all} wrong, {empty_all} not done yet "
          + "█" * (30 * pct // 100) + "░" * (30 - 30 * pct // 100))
    print(verdict_line("Overall", done, total, bad_all, empty_all, 0,
                       "now the PDF (your explanations and measurements) and the oral check"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
