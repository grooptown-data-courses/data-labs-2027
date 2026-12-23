#!/usr/bin/env python3
"""Your progress in the relational Labs 1 and 2: the state of your database, your queries, your short answers.

Usage (from the labs-2027 folder, database started):
    python3 tools/check.py --lab 1          # Lab 1, Aurora General Hospital (Parts 1-5)
    python3 tools/check.py --lab 2          # Lab 2, Pebble Bank (Parts 1-4, database bank)
    python3 tools/check.py --lab 1 --part 2 # one part only
    python3 tools/check.py --native         # native PostgreSQL: the psql on your PATH (127.0.0.1:5432, user isep)
    python3 tools/check.py --no-memory      # only the current state (see "never takes back a ✓" below)

What it reads (it never changes your data):
  - Lab 1 Part 1: your eight tables, tested BY THEIR BEHAVIOUR: for each table it tries rows that must be accepted
    and rows that must be refused (same key twice, a CHECK broken, a foreign key to nothing, a department closed...), in
    ONE transaction that is always rolled back, and reads the SQLSTATE of each try;
  - the state your Part 2 statements and your views left (catalog and data queries);
  - your queries in my_queries/lab1.sql / lab2.sql, one per "-- N.M" line, in READ ONLY transactions: number of rows
    and a fingerprint of the key columns (stay_id, rx_id, mrn, rpps, code; payment_id, customer_id in Lab 2) and of
    the named value columns, compared with the reference of every state of the lab (the values are not printed);
  - your short answers in my_answers.py (ids L1-... / L2-...), read by running the file (never imported), compared
    with a sha256 fingerprint of the expected answer (tools/checkpoints.json holds no answer in clear).
For each step: ✓ or ✗ with a hint, then "Part N: x / y checks right · w wrong, e not done yet" and, on a new
line, "Part N: z% right · ✓ done | ✗ not done yet: …" (z = right checks only); the same two lines for the lab, with
a bar. ★ = stretch, counted apart. A table given by tools/catchup.py shows ↺ and is not counted as right.
Never takes back a ✓: a step right once is remembered in .check_progress.json (this folder) and shown "done
earlier" when a later step changes the data on purpose; answers are never remembered.
Python 3.8+ standard library only. Teacher option: --compose "docker compose -p name" (or LABS_COMPOSE).
"""
import argparse
import hashlib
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
    def __init__(self, args, dbname="isep"):
        """Lab 1 works in the database isep, Lab 2 in the database bank (Pebble Bank, scripts/lab2-bank.sql)."""
        if args.native:
            self.base = ["psql", "-h", args.host, "-p", str(args.port), "-U", "isep", "-d", dbname]
            self.env = dict(os.environ, PGPASSWORD=os.environ.get("PGPASSWORD", "isep"))
        else:
            self.base = shlex.split(args.compose) + ["exec", "-T", "db", "psql", "-U", "isep", "-d", dbname]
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

    def script(self, text, timeout=60):
        """Run a whole script (not read-only: the caller wraps it in BEGIN ... ROLLBACK); (ok, stdout+stderr, err)."""
        args = self.base + ["-X", "-q", "-v", "ON_ERROR_STOP=1"]
        try:
            p = subprocess.run(args, input=text, cwd=LABS_DIR, env=self.env, capture_output=True, text=True,
                               timeout=timeout)
        except (FileNotFoundError, subprocess.TimeoutExpired) as exc:
            return False, "", str(exc)
        err = [ln for ln in p.stderr.splitlines() if ln.startswith(("ERROR", "psql:"))]
        return p.returncode == 0, p.stdout + p.stderr, (err[-1] if err else p.stderr.strip()[:200]).replace(
            "psql:<stdin>:", "line ")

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


# ------------------------------------------------------------------------------------------- Lab 1 probes
# A probe group = setup statements + probes, run in ONE transaction that is always rolled back (nothing you see
# changes; an identity column may skip a few numbers, which is normal). Each probe runs in its own sub-block and
# reports its SQLSTATE: "00000" accepted, 23505 UNIQUE / PRIMARY KEY, 23514 CHECK, 23503 FOREIGN KEY, 23502 NOT NULL.
OK = "00000"
T = "'2027-03-10 10:00+01'"
T2 = "'2027-03-12 09:00+01'"
T0 = "'2027-03-09 08:00+01'"
W = "(SELECT dept_id FROM departments WHERE code = '{}')"
P = "(SELECT patient_id FROM patients WHERE mrn = 'MRN-ZZA')"
D = "(SELECT doctor_id FROM doctors WHERE rpps = 'ZZ-RPPS-1')"
S = "(SELECT stay_id FROM stays WHERE patient_id = (SELECT patient_id FROM patients WHERE mrn = 'MRN-ZZA') LIMIT 1)"
SETUP_DEPTS = ["INSERT INTO departments (code, name, capacity) VALUES ('ZZA', 'Probe department A', 5), ('ZZB', 'Probe department B', 5)"]
SETUP_DOCTOR = SETUP_DEPTS + [f"INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-1', 'Dr Probe', {W.format('ZZA')})"]
SETUP_STAY = SETUP_DOCTOR + ["INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-ZZA', 'Probe Patient', 'none')"]
SETUP_RX = SETUP_STAY + [f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
                         f"VALUES ({P}, {D}, {W.format('ZZA')}, {T})"]


def identity(table, col):
    return (f"the key {col} is generated (GENERATED ALWAYS AS IDENTITY)",
            f"ASSERT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'public.{table}'::regclass "
            f"AND attname = '{col}' AND attidentity <> '')", OK)


PROBES = {
    "departments": ([], [
        ("a department is accepted", "INSERT INTO departments (code, name, capacity) VALUES ('ZZA', 'Probe department', 5)", OK),
        ("the same code twice is refused (UNIQUE)",
         "INSERT INTO departments (code, name, capacity) VALUES ('ZZA', 'Probe bis', 5)", "23505"),
        ("capacity 0 is refused (CHECK capacity > 0)",
         "INSERT INTO departments (code, name, capacity) VALUES ('ZZB', 'Probe', 0)", "23514"),
        ("a department without a name is refused (NOT NULL)",
         "INSERT INTO departments (code, name, capacity) VALUES ('ZZC', NULL, 5)", "23502"),
        ("a department without a code is refused (NOT NULL)",
         "INSERT INTO departments (code, name, capacity) VALUES (NULL, 'Probe', 5)", "23502"),
        identity("departments", "dept_id")]),
    "patients": ([], [
        ("a patient never asked about allergies (NULL) is accepted",
         "INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-ZZA', 'Probe Patient', NULL)", OK),
        ("the same MRN twice is refused (UNIQUE)",
         "INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-ZZA', 'Probe bis', 'none')", "23505"),
        ("a patient without a name is refused (NOT NULL)",
         "INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-ZZB', NULL, 'none')", "23502"),
        ("a patient without an MRN is refused (NOT NULL)",
         "INSERT INTO patients (mrn, name, allergies) VALUES (NULL, 'Probe', 'none')", "23502"),
        ("an empty allergies text '' is refused (CHECK allergies <> '')",
         "INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-ZZC', 'Probe', '')", "23514"),
        identity("patients", "patient_id")]),
    "doctors": (SETUP_DEPTS, [
        ("a doctor of a department is accepted",
         f"INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-1', 'Dr Probe', {W.format('ZZA')})", OK),
        ("a locum with no department (NULL) is accepted",
         "INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-2', 'Dr Locum', NULL)", OK),
        ("the same RPPS twice is refused (UNIQUE)",
         "INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-1', 'Dr Bis', NULL)", "23505"),
        ("a doctor without a name is refused (NOT NULL)",
         "INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-3', NULL, NULL)", "23502"),
        ("a department that does not exist is refused (FOREIGN KEY)",
         "INSERT INTO doctors (rpps, name, dept_id) VALUES ('ZZ-RPPS-4', 'Dr Ghost', 999999)", "23503"),
        ("closing department ZZA is accepted (ON DELETE SET NULL)", "DELETE FROM departments WHERE code = 'ZZA'", OK),
        ("... and its doctor stays, with no department", "ASSERT EXISTS (SELECT 1 FROM doctors "
                                                    "WHERE rpps = 'ZZ-RPPS-1' AND dept_id IS NULL)", OK),
        identity("doctors", "doctor_id")]),
    "residents": (SETUP_DOCTOR, [
        ("a doctor in training year 2 is accepted",
         f"INSERT INTO residents (doctor_id, training_year) VALUES ({D}, 2)", OK),
        ("the same doctor twice is refused (PRIMARY KEY)",
         f"INSERT INTO residents (doctor_id, training_year) VALUES ({D}, 3)", "23505"),
        ("a resident who is not a doctor is refused (FOREIGN KEY)",
         "INSERT INTO residents (doctor_id, training_year) VALUES (999999, 1)", "23503"),
        ("training year 7 is refused (CHECK 1 to 6)",
         f"UPDATE residents SET training_year = 7 WHERE doctor_id = {D}", "23514"),
        ("training year 0 is refused (CHECK 1 to 6)",
         f"UPDATE residents SET training_year = 0 WHERE doctor_id = {D}", "23514"),
        ("a resident without a training year is refused (NOT NULL)",
         f"UPDATE residents SET training_year = NULL WHERE doctor_id = {D}", "23502"),
        ("deleting the doctor also deletes the resident row (ON DELETE CASCADE)",
         "DELETE FROM doctors WHERE rpps = 'ZZ-RPPS-1'", OK)]),
    "beds": (SETUP_DEPTS, [
        ("bed 7 of department ZZA is accepted", f"INSERT INTO beds (dept_id, bed_no) VALUES ({W.format('ZZA')}, 7)", OK),
        ("bed 7 of ANOTHER department is accepted (the number alone is not the key)",
         f"INSERT INTO beds (dept_id, bed_no) VALUES ({W.format('ZZB')}, 7)", OK),
        ("bed 7 twice in department ZZA is refused (PRIMARY KEY (dept_id, bed_no))",
         f"INSERT INTO beds (dept_id, bed_no) VALUES ({W.format('ZZA')}, 7)", "23505"),
        ("bed number 0 is refused (CHECK bed_no > 0)",
         f"INSERT INTO beds (dept_id, bed_no) VALUES ({W.format('ZZA')}, 0)", "23514"),
        ("a bed of a department that does not exist is refused (FOREIGN KEY)",
         "INSERT INTO beds (dept_id, bed_no) VALUES (999999, 1)", "23503"),
        ("a bed without a department is refused (part of the key)", "INSERT INTO beds (dept_id, bed_no) VALUES (NULL, 1)",
         "23502"),
        ("closing department ZZA deletes its beds (ON DELETE CASCADE)", "DELETE FROM departments WHERE code = 'ZZA'", OK)]),
    "on_call": (SETUP_DOCTOR, [
        ("Dr Probe on call for department ZZA is accepted",
         f"INSERT INTO on_call (doctor_id, dept_id) VALUES ({D}, {W.format('ZZA')})", OK),
        ("... and for department ZZB too (one doctor, many departments)",
         f"INSERT INTO on_call (doctor_id, dept_id) VALUES ({D}, {W.format('ZZB')})", OK),
        ("the same pair twice is refused (PRIMARY KEY (doctor_id, dept_id))",
         f"INSERT INTO on_call (doctor_id, dept_id) VALUES ({D}, {W.format('ZZA')})", "23505"),
        ("a doctor that does not exist is refused (FOREIGN KEY)",
         f"INSERT INTO on_call (doctor_id, dept_id) VALUES (999999, {W.format('ZZA')})", "23503"),
        ("a department that does not exist is refused (FOREIGN KEY)",
         f"INSERT INTO on_call (doctor_id, dept_id) VALUES ({D}, 999999)", "23503"),
        ("closing department ZZB removes it from the rota (ON DELETE CASCADE)", "DELETE FROM departments WHERE code = 'ZZB'", OK),
        ("deleting the doctor removes him from the rota (ON DELETE CASCADE)",
         "DELETE FROM doctors WHERE rpps = 'ZZ-RPPS-1'", OK)]),
    "stays": (SETUP_STAY, [
        ("a stay still in progress is accepted (no discharge yet)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {T})", OK),
        ("a finished stay is accepted",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {W.format('ZZB')}, {T0}, {T})", OK),
        ("a discharge BEFORE the admission is refused (CHECK discharged_at > admitted_at)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {W.format('ZZA')}, {T2}, {T})", "23514"),
        ("a discharge department without a discharge time is refused (CHECK: both or none)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {W.format('ZZA')}, {T})", "23514"),
        ("a discharge time without a discharge department is refused (CHECK: both or none)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {T0}, {T})", "23514"),
        ("a stay without a patient is refused (NOT NULL)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
         f"VALUES (NULL, {D}, {W.format('ZZA')}, {T})", "23502"),
        ("a stay without an admission time is refused (NOT NULL)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, NULL)", "23502"),
        ("a doctor that does not exist is refused (FOREIGN KEY)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, 999999, {W.format('ZZA')}, {W.format('ZZA')}, {T0}, {T})", "23503"),
        ("a discharge department that does not exist is refused (FOREIGN KEY)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, 999999, {T0}, {T})", "23503"),
        ("deleting a patient who has stays is refused (the history is kept)",
         "DELETE FROM patients WHERE mrn = 'MRN-ZZA'", "23503"),
        identity("stays", "stay_id")]),
    "prescriptions": (SETUP_RX, [
        ("paracetamol 1000 mg, 4 a day is accepted",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) "
         f"VALUES ({S}, {D}, 'paracetamol', 1000, 4)", OK),
        ("a dose of 0 mg is refused (CHECK dose_mg > 0)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, {D}, 'x', 0, 1)",
         "23514"),
        ("a dose of 4001 mg is refused (CHECK dose_mg <= 4000)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, {D}, 'x', 4001, 1)",
         "23514"),
        ("7 times a day is refused (CHECK per_day 1 to 6)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, {D}, 'x', 10, 7)",
         "23514"),
        ("0 times a day is refused (CHECK per_day 1 to 6)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, {D}, 'x', 10, 0)",
         "23514"),
        ("a stay that does not exist is refused (FOREIGN KEY)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES (999999, {D}, 'x', 10, 1)",
         "23503"),
        ("a prescription without a drug is refused (NOT NULL)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, {D}, NULL, 10, 1)",
         "23502"),
        ("a prescription without a prescriber is refused (NOT NULL)",
         f"INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day) VALUES ({S}, NULL, 'x', 10, 1)",
         "23502"),
        identity("prescriptions", "rx_id")]),
    "one_open_stay": (SETUP_STAY, [
        ("a first open stay is accepted",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {T})", OK),
        ("a SECOND open stay of the same patient is refused (unique index)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at) "
         f"VALUES ({P}, {D}, {W.format('ZZB')}, {T2})", "23505"),
        ("a finished stay of the same patient is still accepted (the index is partial)",
         f"INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at) "
         f"VALUES ({P}, {D}, {W.format('ZZA')}, {W.format('ZZA')}, {T0}, {T})", OK)]),
}
NEED = {"departments": [], "patients": [], "doctors": ["departments"], "residents": ["departments", "doctors"],
        "beds": ["departments"], "on_call": ["departments", "doctors"], "stays": ["departments", "doctors", "patients"],
        "prescriptions": ["departments", "doctors", "patients", "stays"], "one_open_stay": ["departments", "doctors", "patients", "stays"]}
STEP = {"departments": "1.1", "patients": "1.1", "doctors": "1.2", "residents": "1.2", "beds": "1.3", "on_call": "1.4",
        "stays": "1.5", "prescriptions": "1.6", "one_open_stay": "1.9"}


def run_probes(db, group):
    """[(label, wanted, got)] for a probe group; raises RuntimeError when the setup itself fails."""
    setup, probes = PROBES[group]
    lines = ["SET client_min_messages = notice;", "SET LOCAL lock_timeout = '3s';",
             "SET LOCAL timezone = 'Europe/Paris';"]
    lines += [s + ";" for s in setup]
    for k, (_, sql, _) in enumerate(probes):
        body = (f"IF NOT ({sql[7:]}) THEN RAISE EXCEPTION 'assert' USING ERRCODE = 'P0099'; END IF;"
                if sql.startswith("ASSERT ") else sql + ";")
        lines.append(f"DO $probe$ BEGIN {body} RAISE NOTICE 'PROBE|{k}|00000'; "
                     f"EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'PROBE|{k}|%', SQLSTATE; END $probe$;")
    ok, out, err = db.script("BEGIN;\n" + "\n".join(lines) + "\nROLLBACK;\n")
    if not ok:
        raise RuntimeError(err)
    got = dict(re.findall(r"PROBE\|(\d+)\|(\w+)", out))
    return [(label, want, got.get(str(k), "?")) for k, (label, _, want) in enumerate(probes)]


WHAT = {"00000": "accepted", "23505": "refused by a UNIQUE / PRIMARY KEY", "23514": "refused by a CHECK",
        "23503": "refused by a FOREIGN KEY", "23502": "refused by a NOT NULL", "42P01": "a table is missing",
        "42703": "a column is missing", "P0099": "not true", "?": "not run"}


def probe_step(group):
    def check(db):
        missing = [t for t in NEED[group] + ([group] if group in PROBES and group != "one_open_stay" else [])
                   if not table_exists(db, t)]
        if missing:
            steps = sorted({STEP[t] for t in missing})
            return False, f"not done yet: create table(s) {', '.join(missing)} first ({', '.join(steps)})"
        try:
            res = run_probes(db, group)
        except RuntimeError as exc:
            return False, f"a test row cannot be created: {str(exc)[:150]} (check the columns of {STEP[group]})"
        bad = [(lab, want, got) for lab, want, got in res if got != want]
        if not bad:
            return True, ""
        lab, want, got = bad[0]
        asserts = {label for label, sql, _ in PROBES[group][1] if sql.startswith("ASSERT ")}
        more = f" (+{len(bad) - 1} other test{'s' if len(bad) > 2 else ''})" if len(bad) > 1 else ""
        if lab in asserts:
            return False, f"{lab}: not the case{more}"
        return False, f"{lab}: {WHAT.get(want, want)} expected, got {WHAT.get(got, got)}{more}"
    return check


def catchup_tables(db):
    """Tables built by tools/catchup.py 2 carry the comment 'catch-up' (shown ↺, never right)."""
    ok, rows, _, _ = db.run("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                            "WHERE n.nspname = 'public' AND obj_description(c.oid, 'pg_class') LIKE 'catch-up%'")
    return {r[0] for r in rows} if ok else set()


# ------------------------------------------------------------------------------------------- Lab 1, Part 2
LOADED = {"departments": (8, 8), "patients": (320, 321), "doctors": (36, 37), "residents": (9, 9), "beds": (153, 153),
          "on_call": (22, 22), "stays": (420, 422), "prescriptions": (789, 792)}


def s_loaded(db):
    if not table_exists(db, "drug_limits"):
        return False, "not loaded yet: \\i /labs/scripts/hospital-data.sql (2.1)"
    for t, (lo, hi) in LOADED.items():
        n = int(db.value(f"SELECT count(*) FROM {t}"))
        if not lo <= n <= hi:
            return False, (f"{t} has {n} rows, expected {lo}" + (f" to {hi}" if hi != lo else "")
                           + ": reload with \\i /labs/scripts/hospital-reload.sql, then redo 2.2-2.5")
    deck = db.value("SELECT count(*) FROM patients WHERE mrn IN ('MRN-000101', 'MRN-000102', 'MRN-000103')")
    return deck == "3", "the three patients of the lecture are missing: \\i /labs/scripts/hospital-reload.sql"


def s_fixed(db):
    if not (table_exists(db, "drug_limits") and table_exists(db, "stays")):
        return False, "not done yet: load the data first (2.1)"
    if db.value("SELECT count(*) FROM patients WHERE mrn = 'MRN-000421'") != "1":
        return False, "not done yet: run the late entries first (2.2), Inès Garnier MRN-000421 is not there"
    ok, rows, _, _ = db.run(
        "SELECT r.drug, r.dose_mg::numeric(10,1)::text, r.per_day FROM prescriptions r "
        "JOIN stays s ON s.stay_id = r.stay_id JOIN patients p ON p.patient_id = s.patient_id "
        "WHERE p.mrn = 'MRN-000421' ORDER BY 1, 2, 3")
    got = sorted(tuple(r) for r in rows)
    want = [("amoxicillin", "1000.0", "3"), ("ibuprofen", "400.0", "3"), ("paracetamol", "1000.0", "4")]
    if got != want:
        have = ", ".join(f"{d} {m} x{n}" for d, m, n in got) or "none"
        return False, (f"Inès Garnier's prescriptions are [{have}]: expected paracetamol 1000 x4, amoxicillin "
                       "1000 x3, ibuprofen 400 x3, once each (2.3; a duplicate? DELETE it by its rx_id)")
    ok, rows, _, _ = db.run(
        "SELECT dp.code, x.code, to_char(s.admitted_at AT TIME ZONE 'Europe/Paris', 'YYYY-MM-DD HH24:MI'), "
        "to_char(s.discharged_at AT TIME ZONE 'Europe/Paris', 'YYYY-MM-DD HH24:MI') FROM stays s "
        "JOIN patients p ON p.patient_id = s.patient_id JOIN departments dp ON dp.dept_id = s.admission_dept "
        "LEFT JOIN departments x ON x.dept_id = s.discharge_dept WHERE p.mrn = 'MRN-000155'")
    want = [["EMR", "EMR", "2027-02-26 21:15", "2027-02-27 07:30"]]
    return rows == want, (f"Mia Roux (MRN-000155) has {len(rows)} stay(s) {rows[:2]}: expected one stay in EMR, "
                          "admitted 2027-02-26 21:15, discharged 2027-02-27 07:30 (2.3)")


def s_allergy(db):
    if not (table_exists(db, "drug_limits") and table_exists(db, "stays")):
        return False, "not done yet: load the data first (2.1)"
    v = db.value("SELECT coalesce(allergies, '(NULL)') FROM patients WHERE mrn = 'MRN-000102'")
    return v == "latex", f"Hugo Petit's allergies = {v}: an UPDATE ... WHERE mrn = 'MRN-000102' (2.4)"


def s_discharge(db):
    if not (table_exists(db, "drug_limits") and table_exists(db, "stays")):
        return False, "not done yet: load the data first (2.1)"
    ok, rows, _, _ = db.run(
        "SELECT x.code, to_char(s.discharged_at AT TIME ZONE 'Europe/Paris', 'YYYY-MM-DD HH24:MI') FROM stays s "
        "JOIN patients p ON p.patient_id = s.patient_id LEFT JOIN departments x ON x.dept_id = s.discharge_dept "
        "WHERE p.mrn = 'MRN-000102' AND s.admitted_at = '2027-02-10 08:05+01'")
    if not rows:
        return False, "Hugo Petit's stay of 10 February is missing: \\i /labs/scripts/hospital-reload.sql"
    if rows[0] == ["", ""]:
        return False, "not done yet: Hugo Petit is still in hospital (2.5)"
    return rows[0] == ["CAR", "2027-02-28 07:45"], (f"Hugo Petit discharged from {rows[0][0]} at {rows[0][1]}: "
                                                     "expected CAR, 2027-02-28 07:45 (2.5)")


# ------------------------------------------------------------------------------------------- Lab 1, Part 5
OCCUPANCY = ("SELECT dp.code, dp.capacity, count(s.stay_id), dp.capacity - count(s.stay_id) FROM departments dp "
             "LEFT JOIN stays s ON s.admission_dept = dp.dept_id AND s.discharged_at IS NULL "
             "GROUP BY dp.dept_id, dp.code, dp.capacity")


def s_occupancy_view(db):
    if db.value("SELECT relkind FROM pg_class WHERE oid = to_regclass('public.dept_occupancy')") != "v":
        return False, "not done yet: no view dept_occupancy (5.5)"
    ok, rows, _, _ = db.run("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
                            "AND table_name = 'dept_occupancy'")
    cols = {r[0] for r in rows}
    need = ["code", "capacity", "open_stays", "free_beds"]
    if not set(need) <= cols:
        return False, f"dept_occupancy has the columns {sorted(cols)}: it needs {need} (use AS for the names)"
    diff = db.value(f"SELECT count(*) FROM ((SELECT code, capacity, open_stays, free_beds FROM dept_occupancy "
                    f"EXCEPT {OCCUPANCY}) UNION ALL ({OCCUPANCY} EXCEPT SELECT code, capacity, open_stays, "
                    f"free_beds FROM dept_occupancy)) d")
    return diff == "0", (f"{diff} row(s) of dept_occupancy differ from the real occupancy: every department (LEFT JOIN), "
                         "only the stays with discharged_at IS NULL, in the ON clause")


def s_icu_view(db):
    if db.value("SELECT relkind FROM pg_class WHERE oid = to_regclass('public.icu_doctors')") != "v":
        return False, "not done yet: no view icu_doctors (5.6)"
    opt = db.value("SELECT check_option FROM information_schema.views WHERE table_schema = 'public' "
                   "AND table_name = 'icu_doctors'")
    if opt not in ("CASCADED", "LOCAL"):
        return False, "icu_doctors has no WITH CHECK OPTION"
    lou = db.value("SELECT dp.code FROM doctors d JOIN departments dp ON dp.dept_id = d.dept_id WHERE d.rpps = '90000009901'")
    if lou != "ICU":
        return False, "Dr Lou Bernard (90000009901) is not an ICU doctor: run the first INSERT of 5.6 through the view"
    max_ = db.value("SELECT count(*) FROM doctors WHERE rpps = '90000009902'")
    return max_ == "0", "Dr Max Girard (90000009902) is in doctors: the check option should have refused him"


def s_grant(db):
    if db.value("SELECT to_regrole('student') IS NOT NULL") != "t":
        return False, "no role student: run /labs/db/init/01-student-role.sql once (5.7)"
    if not table_exists(db, "dept_occupancy"):
        return False, "not done yet: create the view dept_occupancy first (5.5)"
    view = db.value("SELECT has_table_privilege('student', 'public.dept_occupancy', 'SELECT')")
    if view != "t":
        return False, "not done yet: GRANT SELECT ON dept_occupancy TO student (5.7)"
    leak = [t for t in ("patients", "stays", "departments", "prescriptions") if table_exists(db, t)
            and db.value(f"SELECT has_table_privilege('student', 'public.{t}', 'SELECT')") == "t"]
    return not leak, f"student can read {leak}: grant the view only, never the tables (REVOKE ... FROM student)"


# ------------------------------------------------------------------------------------------- Lab 2 (Pebble Bank)
BUILD = "the database bank is not built: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql (0.1)"


def s_covering(db):
    if not table_exists(db, "card_history"):
        return False, "not done yet: " + BUILD
    ok, rows, _, _ = db.run("SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'card_history'")
    for (d,) in rows:
        m = re.search(r"USING btree \(([^)]*)\)(?: INCLUDE \(([^)]*)\))?", d)
        if not m:
            continue
        keys = [c.strip() for c in m.group(1).split(",")]
        inc = [c.strip() for c in (m.group(2) or "").split(",") if c.strip()]
        if keys and keys[0] == "account_id" and {"category", "amount"} <= set(keys + inc):
            return True, ""
    return False, ("no covering index on card_history: it must START with account_id and contain category and "
                   "amount (as key columns or in INCLUDE) (2.4; re-create it after 2.6)")


def s_objects(db):
    if not table_exists(db, "card_history"):
        return False, "not done yet: " + BUILD
    if not table_exists(db, "my_objects"):
        return False, "no table my_objects yet in the database bank (3.2)"
    ok, rows, _, _ = db.run("SELECT object_type, count(*) FROM my_objects GROUP BY object_type")
    got = {r[0]: int(r[1]) for r in rows}
    tables = int(db.value("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' "
                          "AND table_type = 'BASE TABLE' AND table_name <> 'my_objects'"))
    views = int(db.value("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' "
                         "AND table_type = 'VIEW'"))
    cols = int(db.value("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' "
                        "AND table_name <> 'my_objects'"))
    idx = int(db.value("SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename <> 'my_objects'"))
    want = {"Table": tables, "View": views, "Column": cols, "Index": idx}
    bad = {k: (got.get(k, 0), v) for k, v in want.items() if got.get(k, 0) != v}
    if bad:
        return False, (f"my_objects (yours, expected now) = {bad}: types named Table / View / Column / Index, "
                       "my_objects itself left out")
    has_con = any(k.startswith("Constraint") or k in ("PRIMARY KEY", "FOREIGN KEY") for k in got)
    return has_con, "add the constraints (information_schema.table_constraints) to my_objects"


def s_lost_update_fixed(db):
    """4.3: after a reset and one of the two fixes, Nadia (PB-0001) has 100 - 30 - 50 = 20.00 €."""
    if not table_exists(db, "accounts"):
        return False, "not done yet: " + BUILD
    v = db.value("SELECT balance FROM accounts WHERE account_id = 1")
    if v == "20.00":
        return True, ""
    if v == "100.00":
        return False, "not done yet: Nadia still has 100.00, play fix 1 or fix 2 of 4.3 (after the reset)"
    if v == "50.00":
        return False, "PB-0001 = 50.00: that is the lost update (30 € lost); reset, then play fix 1 or fix 2 of 4.3"
    if v == "70.00":
        return False, "PB-0001 = 70.00: only one payment went through (the 40001 of REPEATABLE READ); reset, then a fix"
    return False, f"PB-0001 = {v}: reset (\\i /labs/scripts/lab2-tx-reset.sql), then play fix 1 or fix 2 of 4.3"


def s_queue(db):
    """4.5: two workers with SKIP LOCKED sent payments 1 and 2 at the same time; 3 to 10 still wait."""
    if not table_exists(db, "payment_queue"):
        return False, "not done yet: " + BUILD
    ok, rows, _, _ = db.run("SELECT payment_id FROM payment_queue WHERE status = 'sent' ORDER BY payment_id")
    sent = [r[0] for r in rows]
    if not sent:
        return False, "not done yet: no payment is 'sent' yet: play the SKIP LOCKED step of 4.5 (after the reset)"
    if sent == ["1", "2"] and db.value("SELECT count(*) FROM payment_queue WHERE status = 'pending'") == "8":
        return True, ""
    return False, (f"payments sent: {', '.join(sent)}; expected 1 and 2 (one per worker): reset, then play the "
                   "SKIP LOCKED step with both workers COMMITTING their UPDATE")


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


KEYS = ("stay_id", "rx_id", "mrn", "rpps", "code", "payment_id", "customer_id")


def norm(v):
    """Numbers compared at 1 decimal (12.50 = 12.5 = 12.4999), text trimmed and upper case."""
    try:
        return f"{round(float(v), 1):.1f}"
    except ValueError:
        return v.strip().upper()


def q_check(db, qid, sql, ref):
    if not sql:
        return False, f"not written yet: your SELECT under '-- {qid}' in my_queries/"
    if re.match(r"(?is)^\s*(insert|update|delete|create|drop|alter|grant|truncate)\b", sql):
        return False, "write a SELECT here (this file is for queries only)"
    ok, rows, header, err = db.run(sql, csv=True)
    if not ok:
        return False, f"your query fails: {err[:140]}"
    # one reference per database state (Lab 1: right after the load, after each step of Part 2, after 5.6)
    alts = [r for r in ref if r["rows"] == len(rows)]
    if not alts:
        want = sorted({r["rows"] for r in ref})
        return False, f"{len(rows)} rows, expected {' or '.join(map(str, want))} (see the ✅ of the lab text)"
    for key in KEYS:
        if key in header and any(key in r["sets"] for r in alts):
            vals = digest([r[header.index(key)] for r in rows])
            alts = [r for r in alts if r["sets"].get(key) == vals]
            if not alts:
                return False, f"right number of rows, but not the right `{key}` values"
            break
    else:
        need = sorted({k for r in ref for k in r["sets"]}, key=KEYS.index)
        if not need:
            return True, ""
        return False, f"right number of rows; add the column `{need[0]}` to your SELECT so that it can be compared"
    missing = []
    for col in sorted({c for r in alts for c in r.get("pairs", {})}):
        rkey = alts[0]["pair_key"]
        if col not in header or rkey not in header:
            missing.append(col)
            continue
        got = digest([f"{r[header.index(rkey)]}|{norm(r[header.index(col)])}" for r in rows])
        if got not in [r["pairs"].get(col) for r in alts]:
            return False, f"right rows, but the column `{col}` has wrong values"
    if missing:
        return False, (f"right rows; name the column{'s' if len(missing) > 1 else ''} "
                       + ", ".join(f"`{c}` (... AS {c})" for c in missing) + " so that the values can be compared")
    return True, ""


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


def answer_canon(value, kind):
    """The normalised form of a short answer that is hashed: a number at 6 decimals ("20,789" = 20789 = 20789.0),
    a text trimmed, without quotes, brackets or a final dot, in lower case ("B", "b)", "'b'" = "b")."""
    if kind == "num":
        try:
            return f"{float(str(value).replace(',', '').replace(' ', '')):.6f}"
        except ValueError:
            return None
    return str(value).strip().strip("'\"").strip().strip("().").strip().lower()


def answer_hash(aid, value, kind):
    """sha256 of "<id>|<kind>|<normalised answer>", first 16 hex digits (tools/checkpoints.json stores only these)."""
    canon = answer_canon(value, kind)
    if canon is None:
        return None
    return hashlib.sha256(f"{aid}|{kind}|{canon}".encode()).hexdigest()[:16]


def answer_ok(aid, given, wanted):
    """wanted = {"num"|"text": [hash, ...]}: the answer is right when its hash is one of them."""
    return any(answer_hash(aid, given, kind) in hashes for kind, hashes in wanted.items())


# (lab, part, id, label, kind, key, optional, hint)   kind: state | query | answer
CHECKS = [
    (1, 1, "1.1a", "table departments", "state", probe_step("departments"), False, ""),
    (1, 1, "1.1b", "table patients", "state", probe_step("patients"), False, ""),
    (1, 1, "1.2a", "table doctors", "state", probe_step("doctors"), False, ""),
    (1, 1, "1.2b", "table residents (ISA)", "state", probe_step("residents"), False, ""),
    (1, 1, "1.3", "table beds (weak entity)", "state", probe_step("beds"), False, ""),
    (1, 1, "L1-1.3", "why beds is a weak entity", "answer", "L1-1.3", False, "what identifies bed 7?"),
    (1, 1, "1.4", "table on_call (N-N)", "state", probe_step("on_call"), False, ""),
    (1, 1, "1.5", "table stays", "state", probe_step("stays"), False, ""),
    (1, 1, "1.6", "table prescriptions", "state", probe_step("prescriptions"), False, ""),
    (1, 1, "L1-1.7", "INSERTs accepted", "answer", "L1-1.7", False, "run the five INSERTs and count the INSERT 0 1"),
    (1, 1, "L1-1.8", "key generation", "answer", "L1-1.8", False, "PostgreSQL wiki, Don't Do This"),
    (1, 1, "1.9 ★", "one open stay per patient", "state", probe_step("one_open_stay"), True, ""),
    (1, 1, "L1-1.9 ★", "why a partial index", "answer", "L1-1.9", True, "how many finished stays may a patient have?"),
    (1, 2, "2.1", "data loaded", "state", s_loaded, False, ""),
    (1, 2, "L1-2.2a", "late entries refused", "answer", "L1-2.2a", False, "count the ERROR lines of 2.2"),
    (1, 2, "L1-2.2b", "data or schema", "answer", "L1-2.2b", False, "would a hospital accept 10,000 mg?"),
    (1, 2, "2.3", "corrected entries", "state", s_fixed, False, ""),
    (1, 2, "2.4", "Hugo Petit's allergy", "state", s_allergy, False, ""),
    (1, 2, "2.5", "Hugo Petit discharged", "state", s_discharge, False, ""),
    (1, 2, "L1-2.6", "why the DELETE fails", "answer", "L1-2.6", False, "read the DETAIL line of the error"),
    (1, 2, "L1-2.7 ★", "beds gone with Oncology", "answer", "L1-2.7", True, "the count inside the transaction"),
    (1, 4, "L1-4.6", "count(allergies)", "answer", "L1-4.6", False, "compare count(*) and count(allergies)"),
    (1, 5, "L1-5.2", "the NULL trap", "answer", "L1-5.2", False, "what is NULL <> 'penicillin'?"),
    (1, 5, "5.5", "view dept_occupancy", "state", s_occupancy_view, False, ""),
    (1, 5, "5.6", "view icu_doctors WITH CHECK OPTION", "state", s_icu_view, False, ""),
    (1, 5, "L1-5.6", "Dr Max Girard refused", "answer", "L1-5.6", False, "would he be visible in the view?"),
    (1, 5, "5.7 ★", "GRANT to student", "state", s_grant, True, ""),
    (1, 5, "L1-5.7 ★", "no password asked", "answer", "L1-5.7", True, "SELECT ... FROM pg_hba_file_rules"),
    (2, 1, "L2-1.2", "why a sub-query", "answer", "L2-1.2", False, "in which order are the clauses of a SELECT run?"),
    (2, 1, "L2-1.4", "where the online filter goes", "answer", "L2-1.4", False,
     "which rows does LAG see when WHERE channel = 'online' is inside?"),
    (2, 1, "L2-1.5", "RANGE vs ROWS", "answer", "L2-1.5", False, "the two lines of 31 January have the same booked_at"),
    (2, 2, "L2-2.2", "pages of one full read", "answer", "L2-2.2", False, "hit + read on the Seq Scan line of 2.1"),
    (2, 2, "L2-2.3", "Heap Blocks with (account_id)", "answer", "L2-2.3", False, "the Heap Blocks line of 2.3"),
    (2, 2, "2.4", "covering index", "state", s_covering, False, ""),
    (2, 2, "L2-2.6", "skip scan searches", "answer", "L2-2.6", False, "the Index Searches line of 2.6"),
    (2, 2, "L2-2.7", "category = 'groceries'", "answer", "L2-2.7", False, "what fraction of the table is returned?"),
    (2, 2, "L2-2.8 ★", "visibility map after UPDATE", "answer", "L2-2.8", True, "what does the visibility map say?"),
    (2, 3, "3.2", "my_objects", "state", s_objects, False, ""),
    (2, 4, "L2-4.2a", "READ COMMITTED 2nd read", "answer", "L2-4.2a", False, "a new snapshot per statement?"),
    (2, 4, "L2-4.2b", "REPEATABLE READ 2nd read", "answer", "L2-4.2b", False, "one snapshot per transaction?"),
    (2, 4, "L2-4.3a", "lost update", "answer", "L2-4.3a", False, "T2 writes the value it computed from 100.00"),
    (2, 4, "L2-4.3b", "SQLSTATE of the RR error", "answer", "L2-4.3b", False, "\\echo :SQLSTATE right after the error"),
    (2, 4, "4.3", "lost update fixed (PB-0001 = 20.00)", "state", s_lost_update_fixed, False, ""),
    (2, 4, "L2-4.4a", "deadlock_timeout (s)", "answer", "L2-4.4a", False, "SHOW deadlock_timeout;"),
    (2, 4, "L2-4.4b", "avoid the deadlock", "answer", "L2-4.4b", False, "draw the wait-for graph"),
    (2, 4, "L2-4.5", "SQLSTATE of NOWAIT", "answer", "L2-4.5", False, "\\echo :SQLSTATE right after the NOWAIT error"),
    (2, 4, "4.5", "payment queue (SKIP LOCKED)", "state", s_queue, False, ""),
    (2, 4, "L2-4.6 ★", "write skew total", "answer", "L2-4.6", True, "sum of Inès's two balances after both COMMIT"),
]
STAR_QUERIES = {"5.8"}       # query ids that are stretch (★)
CATCHUP_STEPS = {"1.1a": "departments", "1.1b": "patients", "1.2a": "doctors", "1.2b": "residents", "1.3": "beds",
                 "1.4": "on_call", "1.5": "stays", "1.6": "prescriptions"}
TITLE = {(1, 1): "the hospital schema", (1, 2): "load the data, then change it", (1, 3): "joins",
         (1, 4): "aggregates", (1, 5): "sub-queries and views", (2, 1): "window functions", (2, 2): "indexes and plans",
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


PROGRESS = os.path.join(LABS_DIR, ".check_progress.json")


def load_progress():
    try:
        with open(PROGRESS, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def save_progress(done):
    try:
        with open(PROGRESS, "w", encoding="utf-8") as fh:
            json.dump(done, fh, indent=1, sort_keys=True)
    except OSError:
        pass


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lab", type=int, choices=(1, 2), default=1)
    ap.add_argument("--part", type=int)
    ap.add_argument("--native", action="store_true")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", default=os.environ.get("PG_PORT", "5432"))
    ap.add_argument("--compose", default=os.environ.get("LABS_COMPOSE", "docker compose"))
    ap.add_argument("--no-memory", action="store_true",
                    help="current state only: do not show the steps right earlier as 'done earlier'")
    a = ap.parse_args()

    db = DB(a, "bank" if a.lab == 2 else "isep")
    db_ok = True
    try:
        db.value("SELECT 1")
    except RuntimeError as exc:
        db_ok = False
        if a.lab == 2 and "does not exist" in str(exc):
            print("!! the database bank does not exist yet (Lab 2, step 0.1). Build it with:\n"
                  "   docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql\n"
                  "   The answers of my_answers.py are still checked below.")
        else:
            print(f"!! cannot query the database ({exc}).\n   Not started yet? `docker compose up -d --wait`, then "
                  f"`python3 tools/check_env.py` (Part 0). The answers of my_answers.py are still checked below.")
    if not a.native and not shutil.which(shlex.split(a.compose)[0]):
        db_ok = False
    answers, err = load_answers()
    if err:
        print("!!", err)
    queries = read_queries(a.lab)
    refs = EXPECTED["queries"][str(a.lab)]
    given_tables = catchup_tables(db) if db_ok and a.lab == 1 else set()
    memory = {} if a.no_memory else load_progress()
    done = memory.setdefault(f"lab{a.lab}", [])

    def query_part(qid):
        return int(qid.split(".")[0])

    parts = sorted({p for lab, p, *_ in CHECKS if lab == a.lab} | {query_part(q) for q in refs})
    all_parts = parts
    if a.part:
        parts = [a.part]
    tot = [0, 0, 0, 0, 0, 0, 0]                      # right, total, ★ right, ★ total, wrong, not done, given (↺)
    for part in parts:
        print(f"\nLab {a.lab}, Part {part}: {TITLE[(a.lab, part)]}")
        ok_n = n = ok_s = n_s = bad = empty = given_n = 0
        rows = [c for c in CHECKS if c[0] == a.lab and c[1] == part]
        rows += [(a.lab, part, qid + (" ★" if qid in STAR_QUERIES else ""), "your query (my_queries/lab%d.sql)" % a.lab,
                  "query", qid, qid in STAR_QUERIES, "") for qid in refs if query_part(qid) == part]
        for _, _, cid, label, kind, key, optional, hint in rows:
            mark, earlier = "", False
            if kind == "answer":
                given = answers.get(key)
                if given is None:
                    good, why = False, "not answered yet: write it in my_answers.py"
                else:
                    good = answer_ok(key, given, EXPECTED["answers"][key])
                    why = f"{given!r} is not right. Hint: {hint}"
            elif not db_ok:
                good, why = False, "database not reachable (see !! above)"
            else:
                try:
                    good, why = (q_check(db, key, queries.get(key), refs[key]) if kind == "query" else key(db))
                except Exception as exc:  # noqa: BLE001  (a half-built schema must not stop the other checks)
                    good, why = False, f"not done yet ({str(exc)[:120]})"
                if good and CATCHUP_STEPS.get(cid) in given_tables and cid not in done:
                    good, mark = False, "↺"
                    why = "given by the catch-up (tools/catchup.py 2): write your own CREATE TABLE for the hand-in"
                if kind != "answer" and not good and not mark and cid in done:
                    good, earlier = True, True                 # never take back a ✓ (lab rule 19)
                if good and kind != "answer" and not earlier and cid not in done:
                    done.append(cid)
            tail = ("  Well done" + ("  (done earlier; now: " + why + ")" if earlier else "")) if good else f"  -> {why}"
            print(f"  {mark or ('✓' if good else '✗')} {cid:<10} {label}{tail}")
            if optional:
                n_s, ok_s = n_s + 1, ok_s + good
            else:
                n, ok_n = n + 1, ok_n + good
                if mark:
                    given_n += 1
                elif not good and is_not_done(why):
                    empty += 1
                elif not good:
                    bad += 1
        print(f"  Part {part}: {ok_n} / {n} checks right · {bad} wrong, {empty} not done yet"
              + (f", {given_n} given (↺)" if given_n else "") + (f"   ★ {ok_s} / {n_s}" if n_s else ""))
        later = [p for p in all_parts if p > part]
        nxt = f"go to Part {later[0]}" if later else f"Lab {a.lab} is finished"
        print("  " + verdict_line(f"Part {part}", ok_n, n, bad, empty, given_n, nxt))
        tot = [tot[0] + ok_n, tot[1] + n, tot[2] + ok_s, tot[3] + n_s, tot[4] + bad, tot[5] + empty, tot[6] + given_n]
    if not a.no_memory:
        save_progress(memory)
    pct = 100 * tot[0] // tot[1] if tot[1] else 0                # right checks only; floor: 100 only when all right
    print(f"\nLab {a.lab}: {tot[0]} / {tot[1]} core checks right · {tot[4]} wrong, {tot[5]} not done yet "
          + "█" * (30 * pct // 100) + "░" * (30 - 30 * pct // 100) + f"   ★ {tot[2]} / {tot[3]}")
    print(verdict_line(f"Lab {a.lab}", tot[0], tot[1], tot[4], tot[5], tot[6],
                       "write the explanations in your report (one answer per question number)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
