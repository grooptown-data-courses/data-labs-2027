-- Lab 1 (Aurora General Hospital), Parts 3-5: YOUR queries, one per question, checked by
--   python3 tools/check.py --lab 1
--
-- Rules: keep each "-- N.M" line as it is; write ONE SELECT under it, ending with ';'. The checker runs it in a
-- READ ONLY transaction (it can change nothing) and compares the number of rows, the key column the question
-- asks for (stay_id, rx_id, mrn, rpps or code) and the named value columns (open_stays, occupancy_pct, ...) with
-- the reference. Select the columns each question names, with the same names (use AS).
-- You can also run this file in psql:  \i /labs/my_queries/lab1.sql

-- What a filled section looks like (another question, not one of yours; without the first "--" of each line):
--   -- 3.99 Prescriptions of morphine, with the MRN of the patient (columns: rx_id, mrn, dose_mg)
--   SELECT r.rx_id, p.mrn, r.dose_mg
--   FROM prescriptions r
--   JOIN stays s    ON s.stay_id = r.stay_id
--   JOIN patients p ON p.patient_id = s.patient_id
--   WHERE r.drug = 'morphine';

-- 3.2 Patients in hospital now, with their department and their doctor (columns: stay_id, mrn, patient, code, doctor)


-- 3.3 Patients registered but never admitted (columns: mrn, name)


-- 3.4 Every doctor with the name of their department, locums included (columns: rpps, doctor, department)


-- 3.5 Residents with their training year and the code of their department (columns: rpps, name, training_year, code)


-- 3.6 Transfers: finished stays discharged from another department (columns: stay_id, admitted_in, discharged_from)


-- 3.7 On-call gap: departments with nobody on the night rota (columns: code, name)


-- 3.8 Doctors on call for a department that is not their home department (columns: rpps, name, on_call_for)


-- 4.2 Bed occupancy now, every department (columns: code, capacity, open_stays, occupancy_pct rounded to 1 decimal)


-- 4.3 Departments whose bed list does not match their capacity (columns: code, capacity, beds)


-- 4.4 Average length of the finished stays in days, per admission department (columns: code, avg_days rounded to 1 decimal)


-- 4.5 Prescriptions above the pharmacy's daily limit (columns: rx_id, mrn, drug, daily_mg)


-- 4.6 Patients in hospital now who were never asked about allergies (columns: mrn, name, code)


-- 5.1 Allergy conflicts: amoxicillin for a patient allergic to penicillin (columns: rx_id, mrn, name)


-- 5.2 Amoxicillin prescriptions for patients never asked about allergies (columns: rx_id, mrn, name)


-- 5.3 Readmissions: patients with at least two stays (columns: mrn, name, stays)


-- 5.4 Doctors who never wrote a prescription (columns: rpps, name)


-- 5.8 ★ The longest finished stay of each admission department, ties kept (columns: code, stay_id, days rounded to 1 decimal)


-- =====================================================================================================
-- Hand-in only (not checked by check.py): this file is handed in with your report, next to the PDF.
-- Paste under each line the CREATE statements you ran in Part 1 (they are already in your database: do not
-- run this part again with \i). The teacher's grader runs each section on an EMPTY copy of the schema that
-- holds only the tables of the steps before it, then tests the rules of the step.
-- =====================================================================================================

-- What a filled section looks like (another table, not one of yours; several statements are fine):
--   -- 1.99 Table rooms: a room belongs to a department; its number is unique inside the department
--   CREATE TABLE rooms (
--     dept_id  integer REFERENCES departments ON DELETE CASCADE,   -- the department of the room (part of the key)
--     room_no  integer CHECK (room_no > 0),                  -- the number on the door, 1, 2, 3...
--     PRIMARY KEY (dept_id, room_no)                         -- room 12 exists in many departments, once per department
--   );

-- 1.2 Tables doctors and residents (ISA)


-- 1.3 Table beds (weak entity)


-- 1.4 Table on_call (N-N)


-- 1.5 Table stays (with its two CHECK rules)


-- 1.6 Table prescriptions


-- 1.9 ★ The unique index "one open stay per patient"


-- 5.5 View dept_occupancy (code, capacity, open_stays, free_beds)


-- 5.6 View icu_doctors WITH CHECK OPTION
