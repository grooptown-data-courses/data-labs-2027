#!/usr/bin/env python3
"""TEACHER (shipped, harmless): writes scripts/hospital-data.sql, the data of Lab 1 (Aurora General Hospital).

    python3 scripts/make_hospital_data.py            # rewrites scripts/hospital-data.sql
    python3 scripts/make_hospital_data.py --check    # exit 1 if the file on disk differs from a fresh generation

Every value is invented: no real patient, doctor or identifier. Names are random pairs of common first and last
names; MRN and RPPS-like numbers are sequential fictional codes. The generator is seeded (random.Random(2027)),
so every run writes the same bytes: the expected results of the lab (tools/checkpoints.json) depend on it.
The first rows are the ones of the Lecture 1 deck (departments EMR, CAR, ICU; Léa Martin twice, Hugo Petit; Dr Amina
Diallo, Dr Paul Moreau, Dr Chen Li, Dr Sofia Rossi; the three stays and the paracetamol prescription), so the
lecture and the lab tell one story. The story's "now" is Sunday 28 February 2027, 08:00 (Paris): open stays are
the patients still in hospital at that time. Python 3.8+ standard library only.
"""
import argparse
import datetime as dt
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "hospital-data.sql")
NOW = dt.datetime(2027, 2, 28, 8, 0)

DEPARTMENTS = [  # code, name, capacity, beds missing from the bed table (closed for works)
    ("EMR", "Emergency", 24, []), ("CAR", "Cardiology", 30, [29, 30]), ("ICU", "Intensive Care", 12, []),
    ("PED", "Paediatrics", 20, []), ("ORT", "Orthopaedics", 22, [22]), ("GER", "Geriatrics", 18, []),
    ("MAT", "Maternity", 16, []), ("ONC", "Oncology", 14, []),
]
FIRST = ["Léa", "Hugo", "Emma", "Louis", "Chloé", "Gabriel", "Inès", "Raphaël", "Jade", "Arthur", "Lina", "Jules",
         "Manon", "Adam", "Zoé", "Noah", "Sarah", "Nathan", "Camille", "Ethan", "Yasmine", "Karim", "Mei", "Lucas",
         "Fatou", "Tom", "Alice", "Omar", "Clara", "Théo", "Nour", "Paul", "Elif", "Marc", "Aya", "Victor", "Ana",
         "Samuel", "Mia", "Ibrahim", "Julie", "Yanis", "Sofia", "Antoine", "Amina", "Kenji", "Rose", "Malik"]
LAST = ["Martin", "Petit", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Durand", "Leroy", "Moreau",
        "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "David", "Bertrand", "Roux", "Vincent", "Fournier",
        "Morel", "Girard", "André", "Mercier", "Dupont", "Lambert", "Bonnet", "Francois", "Martinez", "Legrand",
        "Garnier", "Faure", "Rousseau", "Blanc", "Guerin", "Muller", "Henry", "Roussel", "Nicolas", "Perrin",
        "Diallo", "Nguyen", "Benali", "Haddad", "Rossi", "Silva", "Kowalski", "Traoré", "Li", "Yilmaz"]
ALLERGY = ["penicillin", "latex", "ibuprofen", "iodine contrast", "peanuts", "codeine"]
# drug -> (doses in mg, per_day choices); the pharmacy's daily limits are in drug_limits (fictional values)
DRUGS = {"paracetamol": ([500, 1000], [3, 4]), "ibuprofen": ([200, 400], [2, 3]),
         "amoxicillin": ([500, 1000], [2, 3]), "morphine": ([5, 10], [4, 6]), "enoxaparin": ([40], [1]),
         "furosemide": ([20, 40], [1, 2]), "metformin": ([500, 1000], [2])}
LIMITS = [("paracetamol", 4000), ("ibuprofen", 1200), ("amoxicillin", 3000), ("morphine", 60),
          ("enoxaparin", 100), ("furosemide", 80), ("metformin", 2000)]
N_PATIENTS, N_DOCTORS, N_STAYS = 320, 36, 420


def q(s):
    return "NULL" if s is None else "'" + str(s).replace("'", "''") + "'"


def ts(t):
    return "NULL" if t is None else f"'{t:%Y-%m-%d %H:%M}+01'"


def build():
    r = random.Random(2027)
    dept_ids = {code: i + 1 for i, (code, *_) in enumerate(DEPARTMENTS)}
    # ---------------- doctors: the 4 of the deck, then 32 more; 2 locums (no department); MAT has no doctor on call
    doctors = [("90000000011", "Dr Amina Diallo", 1), ("90000000022", "Dr Paul Moreau", None),
               ("90000000033", "Dr Chen Li", 3), ("90000000044", "Dr Sofia Rossi", 3)]
    used = {d[1] for d in doctors}
    plan = ["EMR"] * 5 + ["CAR"] * 5 + ["ICU"] * 2 + ["PED"] * 4 + ["ORT"] * 4 + ["GER"] * 4 + ["MAT"] * 3 \
        + ["ONC"] * 4 + [None]
    for k, code in enumerate(plan):
        while True:
            name = f"Dr {r.choice(FIRST)} {r.choice(LAST)}"
            if name not in used:
                used.add(name)
                break
        doctors.append((f"9000000{1055 + 11 * k:04d}", name, dept_ids[code] if code else None))
    assert len(doctors) == N_DOCTORS
    residents = [(3, 2)] + [(d, r.randint(1, 6)) for d in r.sample(range(5, N_DOCTORS + 1), 8)]
    residents.sort()
    by_dept = {}
    for i, (_, _, w) in enumerate(doctors, 1):
        by_dept.setdefault(w, []).append(i)
    # ---------------- on-call rota: the deck's 3 rows, then 2 per department from the department's own doctors; none for MAT
    on_call = {(1, 1), (1, 2), (2, 1)}
    for code, wid in dept_ids.items():
        if code == "MAT":
            continue
        for d in r.sample(by_dept[wid], min(2, len(by_dept[wid]))):
            on_call.add((d, wid))
    for d in r.sample(range(5, N_DOCTORS + 1), 6):   # a few doctors also cover another department
        w = r.choice([v for c, v in dept_ids.items() if c != "MAT"])
        on_call.add((d, w))
    on_call = sorted(on_call)
    # ---------------- patients: the deck's 3, then invented ones (some homonyms on purpose)
    patients = [("MRN-000101", "Léa Martin", "penicillin"), ("MRN-000102", "Hugo Petit", None),
                ("MRN-000103", "Léa Martin", "none")]
    for k in range(4, N_PATIENTS + 1):
        x = r.random()
        allergy = "none" if x < 0.55 else None if x < 0.77 else r.choice(ALLERGY)
        patients.append((f"MRN-{100 + k:06d}", f"{r.choice(FIRST)} {r.choice(LAST)}", allergy))
    # ---------------- stays: the deck's 3, then N_STAYS - 3 between 4 Jan and 28 Feb 2027
    stays = [(1, 1, 1, 2, dt.datetime(2027, 2, 8, 8, 2), dt.datetime(2027, 2, 11, 10, 30)),
             (1, 2, 2, 2, dt.datetime(2027, 1, 28, 9, 10), dt.datetime(2027, 1, 30, 11, 0)),
             (2, 1, 1, None, dt.datetime(2027, 2, 10, 8, 5), None)]
    # (the deck's stay 2 is 1-3 March; the lab's "now" is 28 February, so here it is 28-30 January)
    open_patients = {2}
    capacity = {dept_ids[c]: cap for c, _, cap, _ in DEPARTMENTS}
    open_per_dept = {1: 1}
    never = set(r.sample(range(4, N_PATIENTS + 1), 41))        # patients registered but never admitted
    candidates = [p for p in range(1, N_PATIENTS + 1) if p not in never]
    dept_codes = [c for c, *_ in DEPARTMENTS if c != "ONC"]          # oncology opened on 1 March: no stay yet
    weights = {"EMR": 6, "CAR": 4, "ICU": 2, "PED": 3, "ORT": 3, "GER": 3, "MAT": 2}
    start = dt.datetime(2027, 1, 4, 0, 0)
    queue = candidates[:]                                       # every candidate gets at least one stay
    r.shuffle(queue)
    while len(stays) < N_STAYS:
        p = queue.pop() if queue else r.choice(candidates)
        code = r.choices(dept_codes, [weights[c] for c in dept_codes])[0]
        w = dept_ids[code]
        adm = start + dt.timedelta(minutes=r.randrange(0, int((NOW - start).total_seconds() // 60) - 30))
        length = dt.timedelta(hours=r.choice([6, 10, 20, 30, 50, 75, 100, 140, 200, 260]) + r.random() * 6)
        dis = adm + length
        doc = r.choice(by_dept[w])
        if dis > NOW:                                           # still in hospital on 28 Feb, 08:00
            if p in open_patients or open_per_dept.get(w, 0) >= capacity[w] // 2:
                continue
            open_patients.add(p)
            open_per_dept[w] = open_per_dept.get(w, 0) + 1
            stays.append((p, doc, w, None, adm, None))
            continue
        out = w
        if code in ("EMR", "ICU") and r.random() < 0.3:         # transferred, discharged from another department
            out = dept_ids[r.choice(["CAR", "ORT", "GER"])]
        stays.append((p, doc, w, out, adm, dis))
    # sort by admission time, but keep the deck's 3 stays first (stay_id 1, 2, 3)
    stays = stays[:3] + sorted(stays[3:], key=lambda s: s[4])
    # ---------------- prescriptions: the deck's one, then 0-4 per stay; planted cases for the lab questions
    rx = [(3, 1, "paracetamol", 1000, 4)]
    allergic = {i for i, (_, _, a) in enumerate(patients, 1) if a == "penicillin"}
    for sid, (p, doc, w, _, _, _) in enumerate(stays, 1):
        if sid <= 3:
            continue
        for _ in range(r.choice([0, 1, 1, 2, 2, 3, 4])):
            drug = r.choice(list(DRUGS))
            if drug == "amoxicillin" and p in allergic:
                continue                                        # the conflicts are planted below, on purpose
            doses, per = DRUGS[drug]
            prescriber = doc if r.random() < 0.8 else r.choice(by_dept[w])
            rx.append((sid, prescriber, drug, r.choice(doses), r.choice(per)))
    # planted: 4 prescriptions above the daily limit, 2 amoxicillin given to penicillin-allergic patients,
    # 3 amoxicillin given to patients never asked about allergies (allergies IS NULL)
    def stays_of(pred):
        return [sid for sid, s in enumerate(stays, 1) if sid > 3 and pred(s)]
    for sid in r.sample(stays_of(lambda s: True), 2):
        rx.append((sid, stays[sid - 1][1], "paracetamol", 1000, 6))
    for sid in r.sample(stays_of(lambda s: True), 1):
        rx.append((sid, stays[sid - 1][1], "morphine", 20, 6))
    for sid in r.sample(stays_of(lambda s: True), 1):
        rx.append((sid, stays[sid - 1][1], "ibuprofen", 800, 3))
    pen = stays_of(lambda s: s[0] in allergic)
    for sid in r.sample(pen, 2):
        rx.append((sid, stays[sid - 1][1], "amoxicillin", 1000, 3))
    unknown = stays_of(lambda s: patients[s[0] - 1][2] is None)
    for sid in r.sample(unknown, 3):
        rx.append((sid, stays[sid - 1][1], "amoxicillin", 500, 3))
    beds = [(dept_ids[c], b) for c, _, cap, missing in DEPARTMENTS for b in range(1, cap + 1) if b not in missing]
    return doctors, residents, on_call, patients, stays, rx, beds


def write(f, table, cols, rows, identity):
    over = " OVERRIDING SYSTEM VALUE" if identity else ""
    f.write(f"INSERT INTO {table} ({', '.join(cols)}){over} VALUES\n")
    f.write(",\n".join("  (" + ", ".join(v for v in row) + ")" for row in rows) + ";\n")


def render():
    doctors, residents, on_call, patients, stays, rx, beds = build()
    out = []
    import io
    f = io.StringIO()
    f.write(HEADER)
    write(f, "departments", ["dept_id", "code", "name", "capacity"],
          [(str(i), q(c), q(n), str(cap)) for i, (c, n, cap, _) in enumerate(DEPARTMENTS, 1)], True)
    write(f, "patients", ["patient_id", "mrn", "name", "allergies"],
          [(str(i), q(m), q(n), q(a)) for i, (m, n, a) in enumerate(patients, 1)], True)
    write(f, "doctors", ["doctor_id", "rpps", "name", "dept_id"],
          [(str(i), q(rp), q(n), "NULL" if w is None else str(w)) for i, (rp, n, w) in enumerate(doctors, 1)], True)
    write(f, "residents", ["doctor_id", "training_year"], [(str(d), str(y)) for d, y in residents], False)
    write(f, "beds", ["dept_id", "bed_no"], [(str(w), str(b)) for w, b in beds], False)
    write(f, "on_call", ["doctor_id", "dept_id"], [(str(d), str(w)) for d, w in on_call], False)
    write(f, "stays", ["stay_id", "patient_id", "doctor_id", "admission_dept", "discharge_dept", "admitted_at",
                       "discharged_at"],
          [(str(i), str(p), str(d), str(a), "NULL" if o is None else str(o), ts(t1), ts(t2))
           for i, (p, d, a, o, t1, t2) in enumerate(stays, 1)], True)
    write(f, "prescriptions", ["rx_id", "stay_id", "doctor_id", "drug", "dose_mg", "per_day"],
          [(str(i), str(s), str(d), q(dr), str(m), str(n)) for i, (s, d, dr, m, n) in enumerate(rx, 1)], True)
    f.write("INSERT INTO drug_limits (drug, max_daily_mg) VALUES\n"
            + ",\n".join(f"  ({q(d)}, {m})" for d, m in LIMITS) + ";\n")
    f.write(FOOTER)
    out.append(f.getvalue())
    counts = dict(departments=len(DEPARTMENTS), patients=len(patients), doctors=len(doctors), residents=len(residents),
                  beds=len(beds), on_call=len(on_call), stays=len(stays), prescriptions=len(rx))
    return out[0].replace("@COUNTS@", " | ".join(str(v) for v in counts.values())), counts


HEADER = r"""-- Aurora General Hospital (fictional): the data of Lab 1, Part 2. GENERATED by scripts/make_hospital_data.py
-- (seeded: every run gives the same rows). Every name and number is invented: no real patient or doctor.
-- The story's "now" is Sunday 28 February 2027, 08:00 (Paris): a stay with discharged_at NULL is a patient
-- still in hospital at that time.
--
-- Run it ONCE, after Part 1 (your eight tables must exist and be empty):
--   \i /labs/scripts/hospital-data.sql
-- It refuses to run when a table is missing, a column is missing or the data is already there (create first,
-- then load). It loads everything in ONE transaction: if one row breaks one of your constraints, nothing is
-- loaded and the error names your constraint (then your constraint is stricter than the hospital's rules).
\set ON_ERROR_STOP on
SET client_min_messages = warning;
SET timezone = 'Europe/Paris';
BEGIN;
DO $guard$
DECLARE
  need text[] := ARRAY[
    'departments:dept_id,code,name,capacity', 'patients:patient_id,mrn,name,allergies',
    'doctors:doctor_id,rpps,name,dept_id', 'residents:doctor_id,training_year', 'beds:dept_id,bed_no',
    'on_call:doctor_id,dept_id',
    'stays:stay_id,patient_id,doctor_id,admission_dept,discharge_dept,admitted_at,discharged_at',
    'prescriptions:rx_id,stay_id,doctor_id,drug,dose_mg,per_day'];
  item text; tbl text; col text; n bigint;
BEGIN
  FOREACH item IN ARRAY need LOOP
    tbl := split_part(item, ':', 1);
    IF to_regclass('public.' || tbl) IS NULL THEN
      RAISE EXCEPTION 'NOT LOADED: table % does not exist yet. Create the eight tables of Part 1 first, then load.', tbl;
    END IF;
    FOREACH col IN ARRAY string_to_array(split_part(item, ':', 2), ',') LOOP
      IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                     WHERE table_schema = 'public' AND table_name = tbl AND column_name = col) THEN
        RAISE EXCEPTION 'NOT LOADED: column %.% is missing. Fix your CREATE TABLE of Part 1 (same names as the lab), then load.', tbl, col;
      END IF;
    END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = ('public.' || tbl)::regclass AND contype = 'p') THEN
      RAISE EXCEPTION 'NOT LOADED: table % has no primary key. Add it (Part 1), then load.', tbl;
    END IF;
    EXECUTE format('SELECT count(*) FROM public.%I', tbl) INTO n;
    IF n > 0 THEN
      RAISE EXCEPTION 'NOT LOADED: table % already holds % row(s). The data is loaded once; to start Part 2 again run  \i /labs/scripts/hospital-reload.sql', tbl, n;
    END IF;
  END LOOP;
END $guard$;
-- the pharmacy's reference list (fictional values of this lab, not medical advice): maximum mg per day
CREATE TABLE IF NOT EXISTS drug_limits (
  drug          text PRIMARY KEY,
  max_daily_mg  numeric NOT NULL CHECK (max_daily_mg > 0)
);
DELETE FROM drug_limits;
"""

FOOTER = r"""-- identity columns: the next generated key follows the loaded rows (the rows above gave their keys explicitly)
DO $seq$
DECLARE t text; c text; s text;
BEGIN
  FOR t, c IN VALUES ('departments', 'dept_id'), ('patients', 'patient_id'), ('doctors', 'doctor_id'),
                     ('stays', 'stay_id'), ('prescriptions', 'rx_id') LOOP
    s := pg_get_serial_sequence('public.' || t, c);
    IF s IS NOT NULL THEN
      EXECUTE format('SELECT setval(%L, (SELECT max(%I) FROM public.%I))', s, c, t);
    END IF;
  END LOOP;
END $seq$;
COMMIT;
SELECT (SELECT count(*) FROM departments) AS departments, (SELECT count(*) FROM patients) AS patients,
       (SELECT count(*) FROM doctors) AS doctors, (SELECT count(*) FROM residents) AS residents,
       (SELECT count(*) FROM beds) AS beds, (SELECT count(*) FROM on_call) AS on_call,
       (SELECT count(*) FROM stays) AS stays, (SELECT count(*) FROM prescriptions) AS prescriptions;
-- expected: @COUNTS@
\unset ON_ERROR_STOP
"""


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    text, counts = render()
    if a.check:
        same = os.path.exists(OUT) and open(OUT, encoding="utf-8").read() == text
        print("hospital-data.sql is " + ("up to date" if same else "STALE: run make_hospital_data.py"))
        return 0 if same else 1
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    print(f"wrote {OUT}: " + ", ".join(f"{k} {v}" for k, v in counts.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
