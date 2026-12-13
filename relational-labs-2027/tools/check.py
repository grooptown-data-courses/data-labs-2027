#!/usr/bin/env python3
"""Your progress in the relational Labs 1 and 2: the state of your database, your queries, your short answers.

Usage (from the labs-2027 folder, database started):
    python3 tools/check.py --lab 1          # Lab 1 (Parts 1-3)
    python3 tools/check.py --lab 2          # Lab 2 (Parts 1-4)
    python3 tools/check.py --lab 1 --part 2 # one part only
    python3 tools/check.py --native         # native PostgreSQL: the psql on your PATH (127.0.0.1:5432, user isep)

What it reads (it never writes: every query runs in a READ ONLY transaction):
  - the tables, constraints, indexes and views you created (catalog queries);
  - your queries in my_queries/lab1.sql / lab2.sql, one per "-- N.M" line: number of rows and, when you select
    `ename` / `empno` / `deptno`, the set of values, compared with the reference (the values are not printed);
  - your short answers in my_answers.py (ids L1-... / L2-...).
For each step: ✓ or ✗ with a hint, then "Part N: x / y checks right · w wrong, e not done yet" and, on a new
line, "Part N: z% right · ✓ done | ✗ not done yet: …" (z = right checks only); the same two lines for the lab, with a bar. ★ = stretch, counted apart.
Python 3.8+ standard library only. Teacher option: --compose "docker compose -p name" (or LABS_COMPOSE).
"""
import argparse
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import subprocess
import sys

LABS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXPECTED = json.load(open(os.path.join(LABS_DIR, "tools", "checkpoints.json"), encoding="utf-8"))
try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass


class DB:
    def __init__(self, args):
        if args.native:
            self.base = ["psql", "-h", args.host, "-p", str(args.port), "-U", "isep", "-d", "isep"]
            self.env = dict(os.environ, PGPASSWORD=os.environ.get("PGPASSWORD", "isep"))
        else:
            self.base = shlex.split(args.compose) + ["exec", "-T", "db", "psql", "-U", "isep", "-d", "isep"]
            self.env = None

    def run(self, sql, csv=False, timeout=60):
        """Run `sql` in a READ ONLY transaction; returns (ok, rows as lists of str, header, error)."""
        script = "BEGIN TRANSACTION READ ONLY;\n" + sql.rstrip().rstrip(";") + ";\nROLLBACK;\n"
        args = self.base + ["-X", "-q", "-v", "ON_ERROR_STOP=1"] + (["--csv"] if csv else ["-At", "-F", "\t"])
        try:
            p = subprocess.run(args, input=script, cwd=LABS_DIR, env=self.env, capture_output=True, text=True,
                               timeout=timeout)
        except FileNotFoundError:
            return False, [], [], f"{args[0]} not found"
        except subprocess.TimeoutExpired:
            return False, [], [], "timeout (60 s)"
        if p.returncode != 0:
            err = [ln for ln in p.stderr.splitlines() if ln.startswith(("ERROR", "psql:"))] or p.stderr.splitlines()
            return False, [], [], (err[-1] if err else "error").replace("psql:<stdin>:", "line ")
        lines = [ln for ln in p.stdout.splitlines() if ln not in ("BEGIN", "ROLLBACK")]
        if csv:
            import csv as _csv
            rows = list(_csv.reader(lines))
            return True, rows[1:], [h.lower() for h in rows[0]] if rows else [], ""
        return True, [ln.split("\t") for ln in lines], [], ""

    def value(self, sql):
        ok, rows, _, err = self.run(sql)
        if not ok:
            raise RuntimeError(err)
        return rows[0][0] if rows and rows[0] else None


# ------------------------------------------------------------------------------------------- state checks
def table_exists(db, name):
    return db.value(f"SELECT to_regclass('public.{name}') IS NOT NULL") == "t"


def con(db, name):
    """(contype, definition, confdeltype) of a constraint in public, or None."""
    ok, rows, _, _ = db.run("SELECT c.contype, pg_get_constraintdef(c.oid), c.confdeltype FROM pg_constraint c "
                            f"JOIN pg_namespace n ON n.oid = c.connamespace WHERE n.nspname = 'public' "
                            f"AND c.conname = '{name}'")
    return rows[0] if ok and rows else None


def s_tables(db):
    names = ["bonus", "dependents", "dept", "emp", "salgrade"]
    missing = [n for n in names if not table_exists(db, n)]
    return not missing, f"missing table(s) {missing}: \\i /labs/scripts/creation.sql"


def s_unique(db):
    c = con(db, "uq_emp_identity")
    if not c:
        return False, "no constraint uq_emp_identity yet (1.3)"
    return c[0] == "u" and "efirst" in c[1] and "ename" in c[1] and "tel" in c[1], f"uq_emp_identity is {c[1]}"


def s_mobile(db):
    c = con(db, "ck_emp_mobile")
    if not c:
        return False, "no constraint ck_emp_mobile yet (1.4)"
    m = re.search(r"~\s*'((?:[^']|'')*)'", c[1])
    if not m:
        return False, f"ck_emp_mobile = {c[1]}: use the regular-expression operator ~"
    rx = m.group(1)
    tests = {"0612345678": True, "0712345678": True, "0149545243": False, "061234567": False, "06123456789": False,
             "0812345678": False, "+33612345678": False, "06 12 34 56": False}
    got = {v: db.value(f"SELECT '{v}' ~ '{rx}'") == "t" for v in tests}
    bad = [v for v in tests if got[v] != tests[v]]
    return not bad, (f"your pattern '{rx}' is wrong for {bad}: anchor it with ^ and $, "
                     "06 or 07, then exactly 8 digits")


def s_cascade(db):
    c = con(db, "fk_dependent_emp")
    if not c:
        return False, "fk_dependent_emp is missing: re-create it (same name) with ON DELETE CASCADE (1.5)"
    return c[2] == "c", "fk_dependent_emp exists but without ON DELETE CASCADE (1.5)"


def s_load(db):
    n = db.value("SELECT count(*) FROM emp") if table_exists(db, "emp") else None
    nullable = db.value("SELECT is_nullable FROM information_schema.columns WHERE table_schema = 'public' "
                        "AND table_name = 'emp' AND column_name = 'mgr'")
    if nullable != "YES":
        return False, "emp.mgr is still NOT NULL: fix the SCHEMA with one ALTER TABLE (1.6 b)"
    king = db.value("SELECT count(*) FROM emp WHERE ename = 'KING' AND mgr IS NULL")
    if king != "1":
        return False, "KING is not in emp: insert him again after the fix (1.6 b)"
    orig = db.value("SELECT count(*) FROM emp WHERE empno BETWEEN 7369 AND 7934 AND empno <> 7584")
    return orig == "14", f"{orig} of the 14 employees of insert.sql are in emp: re-run the failed inserts (1.6)"


def s_sequence(db):
    ok, rows, _, _ = db.run("SELECT start_value, increment_by, cycle FROM pg_sequences WHERE schemaname = 'public' "
                            "AND sequencename = 'dependents_seq'")
    if not rows:
        return False, "no sequence dependents_seq yet (1.7)"
    start, inc, cyc = rows[0]
    return (start, inc, cyc) == ("8000", "1", "f"), f"dependents_seq: start {start}, increment {inc}, cycle {cyc}"


def s_dependents(db):
    ok, rows, _, _ = db.run("SELECT dno, empno FROM dependents ORDER BY dno")
    got = sorted((r[0], r[1]) for r in rows) if ok else []
    if [d for d, _ in got] != ["8000", "8001", "8002"]:
        return False, f"dependents dno = {[d for d, _ in got]}: 3 inserts with nextval('dependents_seq') (1.8)"
    emps = sorted(e for _, e in got)
    return emps == ["7369", "7369", "7499"], f"dependents of {emps}: two of SMITH 7369, one of ALLEN 7499"


def s_fk_mgr(db):
    c = con(db, "fk_emp_mgr")
    return bool(c) and "REFERENCES emp(empno)" in c[1], "ALTER TABLE emp ADD CONSTRAINT fk_emp_mgr ... (1.10)"


def s_project(db):
    if not table_exists(db, "project"):
        return False, "no table project yet (3.1)"
    ok, rows, _, _ = db.run("SELECT column_name, is_identity, is_nullable FROM information_schema.columns "
                            "WHERE table_schema = 'public' AND table_name = 'project'")
    cols = {r[0]: r for r in rows}
    if "projno" not in cols or cols["projno"][1] != "YES":
        return False, "projno must be an identity column (GENERATED ALWAYS AS IDENTITY, your answer to 1.9)"
    if "pname" not in cols or cols["pname"][2] != "NO":
        return False, "pname must be NOT NULL"
    defs = db.value("SELECT string_agg(pg_get_constraintdef(oid), ' | ') FROM pg_constraint "
                    "WHERE conrelid = 'public.project'::regclass") or ""
    if not re.search(r"UNIQUE \(pname\)", defs):
        return False, "pname must be UNIQUE"
    return bool(re.search(r"CHECK \(\(budget >= ", defs)), "budget needs CHECK (budget >= 0)"


def s_project_emp(db):
    if not table_exists(db, "project_emp"):
        return False, "no table project_emp yet (3.2)"
    defs = db.value("SELECT string_agg(contype::text, '') FROM pg_constraint "
                    "WHERE conrelid = 'public.project_emp'::regclass") or ""
    if "p" not in defs or defs.count("f") < 2:
        return False, "project_emp needs a primary key and 2 foreign keys (to project and emp)"
    n_proj = int(db.value("SELECT count(*) FROM project") or 0)
    n_rows = int(db.value("SELECT count(*) FROM project_emp") or 0)
    if n_proj != 4 or n_rows < 20:
        return False, f"{n_proj} projects and {n_rows} rows: 4 projects and at least 20 rows (3.2)"
    all_p = int(db.value("SELECT count(*) FROM (SELECT empno FROM project_emp GROUP BY empno "
                         "HAVING count(DISTINCT projno) = (SELECT count(*) FROM project)) t"))
    none = int(db.value("SELECT count(*) FROM emp e WHERE NOT EXISTS "
                        "(SELECT 1 FROM project_emp p WHERE p.empno = e.empno)"))
    if all_p < 1:
        return False, "no employee works on ALL the projects (needed for 3.3)"
    return none >= 1, "every employee has a project: leave at least one with none (3.2, 3.9)"


def s_view(db):
    if not table_exists(db, "sales_staff"):
        return False, "no view sales_staff yet (3.5)"
    opt = db.value("SELECT check_option FROM information_schema.views WHERE table_schema = 'public' "
                   "AND table_name = 'sales_staff'")
    if opt not in ("CASCADED", "LOCAL"):
        return False, "sales_staff has no WITH CHECK OPTION"
    oster = db.value("SELECT deptno FROM emp WHERE empno = 7584")
    williams = db.value("SELECT count(*) FROM emp WHERE empno = 7591")
    if oster != "30":
        return False, "OSTER (7584) is not in emp: run the two INSERTs of 3.5 through the view"
    return williams == "0", "WILLIAMS (7591) is in emp: the check option should have refused it"


def s_grant(db):
    if db.value("SELECT to_regrole('student') IS NOT NULL") != "t":
        return False, "no role student: run /labs/db/init/01-student-role.sql once (3.10)"
    view = db.value("SELECT has_table_privilege('student', 'public.sales_staff', 'SELECT')") if table_exists(
        db, "sales_staff") else "f"
    emp = db.value("SELECT has_table_privilege('student', 'public.emp', 'SELECT')")
    if view != "t":
        return False, "GRANT SELECT ON sales_staff TO student (3.10)"
    return emp == "f", "student can read emp: grant the view only, never the table"


def s_covering(db):
    if not table_exists(db, "emp_big"):
        return False, "emp_big is missing: /labs/scripts/lab2-big-table.sql"
    ok, rows, _, _ = db.run("SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'emp_big'")
    for (d,) in rows:
        m = re.search(r"USING btree \(([^)]*)\)(?: INCLUDE \(([^)]*)\))?", d)
        if not m:
            continue
        keys = [c.strip() for c in m.group(1).split(",")]
        inc = [c.strip() for c in (m.group(2) or "").split(",") if c.strip()]
        if keys and keys[0] == "manager_id" and "gender" in keys + inc:
            return True, ""
    return False, ("no covering index on emp_big starting with manager_id and containing gender "
                   "(2.4; re-create it after 2.6)")


def s_objects(db):
    if not table_exists(db, "my_objects"):
        return False, "no table my_objects yet (3.2)"
    ok, rows, _, _ = db.run("SELECT object_type, count(*) FROM my_objects GROUP BY object_type")
    got = {r[0]: int(r[1]) for r in rows}
    tables = int(db.value("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' "
                          "AND table_type = 'BASE TABLE' AND table_name <> 'my_objects'"))
    cols = int(db.value("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' "
                        "AND table_name <> 'my_objects'"))
    idx = int(db.value("SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename <> 'my_objects'"))
    want = {"Table": tables, "Column": cols, "Index": idx}
    bad = {k: (got.get(k, 0), v) for k, v in want.items() if got.get(k, 0) != v}
    if bad:
        return False, f"my_objects (yours, expected) = {bad}: types named Table / Column / Index, my_objects excluded"
    has_con = any(k.startswith("Constraint") or k in ("PRIMARY KEY", "FOREIGN KEY") for k in got)
    return has_con, "add the constraints (information_schema.table_constraints) to my_objects"


# ------------------------------------------------------------------------------------------- your queries
def read_queries(lab):
    path = os.path.join(LABS_DIR, "my_queries", f"lab{lab}.sql")
    if not os.path.exists(path):
        return {}
    blocks, cur = {}, None
    for line in open(path, encoding="utf-8"):
        m = re.match(r"^--\s*(\d+\.\d+)\b", line)
        if m:
            cur = m.group(1)
            blocks[cur] = ""
            continue
        if cur and not line.lstrip().startswith("--"):
            blocks[cur] += line
    out = {}
    for k, body in blocks.items():
        stmts = [s.strip() for s in body.split(";") if s.strip()]
        if stmts:
            out[k] = stmts[-1]
    return out


def digest(values):
    return hashlib.sha256("\n".join(sorted(v.strip().upper() for v in values)).encode()).hexdigest()[:16]


def q_check(db, qid, sql, ref):
    if not sql:
        return False, f"not written yet: your SELECT under '-- {qid}' in my_queries/"
    if re.match(r"(?is)^\s*(insert|update|delete|create|drop|alter|grant|truncate)\b", sql):
        return False, "write a SELECT here (this file is for queries only)"
    ok, rows, header, err = db.run(sql, csv=True)
    if not ok:
        return False, f"your query fails: {err[:140]}"
    # one reference per database state: the 14 original employees, or after Exercise 3 (OSTER added)
    alts = [r for r in ref if r["rows"] == len(rows)]
    if not alts:
        return False, f"{len(rows)} rows, expected {' or '.join(str(r['rows']) for r in ref)} (see the ✅ of LAB)"
    for key in ("ename", "employee", "empno", "deptno"):
        if key in header and any(key in r["sets"] for r in alts):
            vals = digest([r[header.index(key)] for r in rows])
            if vals not in [r["sets"].get(key) for r in alts]:
                return False, f"right number of rows, but not the right `{key}` values"
            return True, ""
    return True, "rows OK (select `ename` too for a full check)"


# ------------------------------------------------------------------------------------------- answers
def load_answers():
    path = os.path.join(LABS_DIR, "my_answers.py")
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


def answer_ok(given, wanted):
    for w in (wanted if isinstance(wanted, list) else [wanted]):
        if isinstance(w, (int, float)):
            try:
                if abs(float(str(given).replace(",", "").replace(" ", "")) - w) < 1e-9:
                    return True
            except ValueError:
                pass
        elif str(given).strip().strip("'\"").strip().strip("().").strip().lower() == str(w).lower():   # "b", "B", "b)" 
            return True
    return False


# (lab, part, id, label, kind, key, optional, hint)   kind: state | query | answer
CHECKS = [
    (1, 1, "1.1", "the 5 tables", "state", s_tables, False, ""),
    (1, 1, "L1-1.2", "DEPENDENTS entity", "answer", "L1-1.2", False, "its key contains the key of EMP"),
    (1, 1, "1.3", "UNIQUE uq_emp_identity", "state", s_unique, False, ""),
    (1, 1, "1.4", "CHECK ck_emp_mobile", "state", s_mobile, False, ""),
    (1, 1, "1.5", "ON DELETE CASCADE", "state", s_cascade, False, ""),
    (1, 1, "1.6", "KING loaded after the schema fix", "state", s_load, False, ""),
    (1, 1, "L1-1.6a", "the failing row", "answer", "L1-1.6a", False, "read the ERROR line of \\i insert.sql"),
    (1, 1, "L1-1.6b", "data or schema", "answer", "L1-1.6b", False, "who is the manager of the president?"),
    (1, 1, "L1-1.6e ★", "one transaction", "answer", "L1-1.6e", True, "run the 5 commands of 1.6 (e)"),
    (1, 1, "L1-1.6f ★", "NULLs and UNIQUE", "answer", "L1-1.6f", True, "is NULL = NULL true?"),
    (1, 1, "1.7", "sequence dependents_seq", "state", s_sequence, False, ""),
    (1, 1, "1.8", "3 dependents with nextval", "state", s_dependents, False, ""),
    (1, 1, "L1-1.9", "key generation", "answer", "L1-1.9", False, "PostgreSQL wiki, Don't Do This"),
    (1, 1, "1.10 ★", "fk_emp_mgr", "state", s_fk_mgr, True, ""),
    (1, 1, "L1-1.10 ★", "loaded with fk_emp_mgr", "answer", "L1-1.10", True, "who is SMITH's manager, inserted when?"),
    (1, 2, "L1-2.8", "comm = NULL", "answer", "L1-2.8", False, "three-valued logic"),
    (1, 2, "L1-2.12", "plain JOIN", "answer", "L1-2.12", False, "who has no manager?"),
    (1, 3, "3.1", "table project", "state", s_project, False, ""),
    (1, 3, "3.2", "join table project_emp", "state", s_project_emp, False, ""),
    (1, 3, "3.5", "view WITH CHECK OPTION", "state", s_view, False, ""),
    (1, 3, "L1-3.5", "WILLIAMS refused", "answer", "L1-3.5", False, "would WILLIAMS be visible in the view?"),
    (1, 3, "L1-3.8", "RANK vs ROW_NUMBER", "answer", "L1-3.8", False, "run both on the tie SCOTT / FORD"),
    (1, 3, "3.10 ★", "GRANT to student", "state", s_grant, True, ""),
    (1, 3, "L1-3.10 ★", "no password asked", "answer", "L1-3.10", True, "SELECT ... FROM pg_hba_file_rules"),
    (2, 1, "L2-1.2", "why a sub-query", "answer", "L2-1.2", False, "logical order of a SELECT"),
    (2, 1, "L2-1.5", "RANGE vs ROWS", "answer", "L2-1.5", False, "JAMES and FORD were hired the same day"),
    (2, 2, "L2-2.2", "blocks over 10 runs", "answer", "L2-2.2", False, "the pg_stat_statements query of 2.2"),
    (2, 2, "L2-2.3", "Heap Blocks with (manager_id)", "answer", "L2-2.3", False, "EXPLAIN (ANALYZE, BUFFERS) of 2.3"),
    (2, 2, "2.4", "covering index", "state", s_covering, False, ""),
    (2, 2, "L2-2.6", "skip scan searches", "answer", "L2-2.6", False, "the Index Searches line of 2.6"),
    (2, 2, "L2-2.7", "gender = 'F'", "answer", "L2-2.7", False, "what fraction of the table is returned?"),
    (2, 2, "L2-2.8 ★", "Heap Fetches after UPDATE", "answer", "L2-2.8", True, "EXPLAIN after the UPDATE of 2.8"),
    (2, 3, "3.2", "my_objects", "state", s_objects, False, ""),
    (2, 4, "L2-4.2a", "READ COMMITTED 2nd read", "answer", "L2-4.2a", False, "a new snapshot per statement?"),
    (2, 4, "L2-4.2b", "REPEATABLE READ 2nd read", "answer", "L2-4.2b", False, "one snapshot per transaction?"),
    (2, 4, "L2-4.3a", "lost update", "answer", "L2-4.3a", False, "B writes the value it computed from 1250"),
    (2, 4, "L2-4.3b", "SQLSTATE of the RR error", "answer", "L2-4.3b", False, "\\set VERBOSITY verbose, or the docs"),
    (2, 4, "L2-4.4a", "deadlock_timeout (s)", "answer", "L2-4.4a", False, "SHOW deadlock_timeout;"),
    (2, 4, "L2-4.4b", "avoid the deadlock", "answer", "L2-4.4b", False, "draw the wait-for graph"),
]
QUERY_PART = {1: 2, 2: 1}   # lab -> the part whose queries are in my_queries/labN.sql
TITLE = {(1, 1): "DDL and integrity constraints", (1, 2): "queries on EMP / DEPT",
         (1, 3): "join table, views, analytics", (2, 1): "window functions", (2, 2): "indexes and plans",
         (2, 3): "data dictionary", (2, 4): "transactions"}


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
    ap.add_argument("--lab", type=int, choices=(1, 2), default=1)
    ap.add_argument("--part", type=int)
    ap.add_argument("--native", action="store_true")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", default=os.environ.get("PG_PORT", "5432"))
    ap.add_argument("--compose", default=os.environ.get("LABS_COMPOSE", "docker compose"))
    a = ap.parse_args()

    db = DB(a)
    db_ok = True
    try:
        db.value("SELECT 1")
    except RuntimeError as exc:
        db_ok = False
        print(f"!! cannot query the database ({exc}).\n   Not started yet? `docker compose up -d --wait`, then "
              f"`python3 tools/check_env.py` (Part 0). The answers of my_answers.py are still checked below.")
    if not a.native and not shutil.which(shlex.split(a.compose)[0]):
        db_ok = False
    answers, err = load_answers()
    if err:
        print("!!", err)
    queries = read_queries(a.lab)
    refs = EXPECTED["queries"][str(a.lab)]

    parts = sorted({p for lab, p, *_ in CHECKS if lab == a.lab} | {QUERY_PART[a.lab]})
    all_parts = parts
    if a.part:
        parts = [a.part]
    tot = [0, 0, 0, 0, 0, 0]                          # right, total, ★ right, ★ total, wrong, not done
    for part in parts:
        print(f"\nLab {a.lab}, Part {part}: {TITLE[(a.lab, part)]}")
        ok_n = n = ok_s = n_s = bad = empty = 0
        rows = [c for c in CHECKS if c[0] == a.lab and c[1] == part]
        if part == QUERY_PART[a.lab]:
            rows += [(a.lab, part, qid, "your query (my_queries/lab%d.sql)" % a.lab, "query", qid, False, "")
                     for qid in refs]
        for _, _, cid, label, kind, key, optional, hint in rows:
            if kind == "answer":
                given = answers.get(key)
                if given is None:
                    good, why = False, "not answered yet: write it in my_answers.py"
                else:
                    good = answer_ok(given, EXPECTED["answers"][key])
                    why = f"{given!r} is not right. Hint: {hint}"
            elif not db_ok:
                good, why = False, "database not reachable (see !! above)"
            else:
                try:
                    good, why = (q_check(db, key, queries.get(key), refs[key]) if kind == "query" else key(db))
                except Exception as exc:  # noqa: BLE001  (a half-built schema must not stop the other checks)
                    good, why = False, f"not done yet ({str(exc)[:120]})"
            note = f" ({why})" if good and kind == "query" and why else ""   # a state hint is only for a ✗
            tail = "  Well done" + note if good else f"  -> {why}"
            print(f"  {'✓' if good else '✗'} {cid:<10} {label}{tail}")
            if optional:
                n_s, ok_s = n_s + 1, ok_s + good
            else:
                n, ok_n = n + 1, ok_n + good
                if not good and is_not_done(why):
                    empty += 1
                elif not good:
                    bad += 1
        print(f"  Part {part}: {ok_n} / {n} checks right · {bad} wrong, {empty} not done yet"
              + (f"   ★ {ok_s} / {n_s}" if n_s else ""))
        later = [p for p in all_parts if p > part]
        nxt = f"go to Part {later[0]}" if later else f"Lab {a.lab} is finished"
        print("  " + verdict_line(f"Part {part}", ok_n, n, bad, empty, 0, nxt))
        tot = [tot[0] + ok_n, tot[1] + n, tot[2] + ok_s, tot[3] + n_s, tot[4] + bad, tot[5] + empty]
    pct = 100 * tot[0] // tot[1] if tot[1] else 0                # right checks only; floor: 100 only when all right
    print(f"\nLab {a.lab}: {tot[0]} / {tot[1]} core checks right · {tot[4]} wrong, {tot[5]} not done yet "
          + "█" * (30 * pct // 100) + "░" * (30 - 30 * pct // 100) + f"   ★ {tot[2]} / {tot[3]}")
    print(verdict_line(f"Lab {a.lab}", tot[0], tot[1], tot[4], tot[5], 0,
                       "write the explanations in your report (one answer per question number)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
