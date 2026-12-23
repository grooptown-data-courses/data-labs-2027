-- Aurora General Hospital (fictional): the REFERENCE schema of Lab 1, Part 1.
-- Used only by the catch-up (python3 tools/catchup.py 2), for a student whose Part 1 is broken and who wants to
-- go on with Parts 2-5. Tables built from this file are marked "catch-up" (a COMMENT ON TABLE): tools/check.py
-- then shows the Part 1 steps as ↺ (given, not right). Your hand-in must contain YOUR statements, not these.
-- Same tables and columns as the Lecture 1 deck (Aurora General Hospital), plus two rules of the lab:
-- allergies never '' (1.1) and a discharge is all or nothing (1.6).
CREATE TABLE departments (
  dept_id    integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  code       text    NOT NULL UNIQUE,
  name       text    NOT NULL,
  capacity   integer NOT NULL CHECK (capacity > 0)
);
CREATE TABLE patients (
  patient_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  mrn        text NOT NULL UNIQUE,
  name       text NOT NULL,
  allergies  text CHECK (allergies <> '')
);
CREATE TABLE doctors (
  doctor_id  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  rpps       text NOT NULL UNIQUE,
  name       text NOT NULL,
  dept_id    integer REFERENCES departments ON DELETE SET NULL
);
CREATE TABLE residents (
  doctor_id     integer PRIMARY KEY REFERENCES doctors ON DELETE CASCADE,
  training_year integer NOT NULL CHECK (training_year BETWEEN 1 AND 6)
);
CREATE TABLE beds (
  dept_id    integer REFERENCES departments ON DELETE CASCADE,
  bed_no     integer CHECK (bed_no > 0),
  PRIMARY KEY (dept_id, bed_no)
);
CREATE TABLE on_call (
  doctor_id  integer REFERENCES doctors ON DELETE CASCADE,
  dept_id    integer REFERENCES departments   ON DELETE CASCADE,
  PRIMARY KEY (doctor_id, dept_id)
);
CREATE TABLE stays (
  stay_id         integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  patient_id      integer NOT NULL REFERENCES patients,
  doctor_id       integer NOT NULL REFERENCES doctors,
  admission_dept  integer NOT NULL REFERENCES departments,
  discharge_dept  integer REFERENCES departments,
  admitted_at     timestamptz NOT NULL,
  discharged_at   timestamptz,
  CHECK (discharged_at > admitted_at),
  CHECK ((discharge_dept IS NULL) = (discharged_at IS NULL))
);
CREATE TABLE prescriptions (
  rx_id      integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stay_id    integer NOT NULL REFERENCES stays,
  doctor_id  integer NOT NULL REFERENCES doctors,
  drug       text    NOT NULL,
  dose_mg    numeric NOT NULL CHECK (dose_mg > 0 AND dose_mg <= 4000),
  per_day    integer NOT NULL CHECK (per_day BETWEEN 1 AND 6)
);
