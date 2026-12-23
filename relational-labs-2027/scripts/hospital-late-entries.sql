-- Lab 1, step 2.2: the night shift's late entries (Saturday 27 February 2027, typed on Sunday morning).
-- Fictional data. Run it ONCE with  \i /labs/scripts/hospital-late-entries.sql  and read every line of output:
-- psql runs each statement on its own (autocommit), so a failed statement does not stop the next ones.
-- Do NOT fix this file: step 2.3 asks you to type the corrected statements yourself.
\unset ON_ERROR_STOP
SET timezone = 'Europe/Paris';

-- 1. A new patient arrives at the emergency department: allergies not asked yet (NULL)
INSERT INTO patients (mrn, name, allergies) VALUES ('MRN-000421', 'Inès Garnier', NULL);

-- 2. Her stay: admitted to Emergency at 23:40 by Dr Amina Diallo, still in hospital
INSERT INTO stays (patient_id, doctor_id, admission_dept, admitted_at)
SELECT p.patient_id, d.doctor_id, dp.dept_id, '2027-02-27 23:40+01'
FROM patients p, doctors d, departments dp
WHERE p.mrn = 'MRN-000421' AND d.rpps = '90000000011' AND dp.code = 'EMR';

-- 3. Paracetamol for her: 1000 mg, 4 times a day
INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day)
SELECT s.stay_id, s.doctor_id, 'paracetamol', 1000, 4
FROM stays s JOIN patients p ON p.patient_id = s.patient_id
WHERE p.mrn = 'MRN-000421' AND s.discharged_at IS NULL;

-- 4. Amoxicillin for her (the doctor wrote "1000 mg, 3 times a day")
INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day)
SELECT s.stay_id, s.doctor_id, 'amoxicillin', 10000, 3
FROM stays s JOIN patients p ON p.patient_id = s.patient_id
WHERE p.mrn = 'MRN-000421' AND s.discharged_at IS NULL;

-- 5. A short stay in Emergency, already over: Mia Roux, admitted Friday 26 at 21:15, sent home Saturday 27 at 07:30
INSERT INTO stays (patient_id, doctor_id, admission_dept, discharge_dept, admitted_at, discharged_at)
SELECT p.patient_id, d.doctor_id, dp.dept_id, dp.dept_id, '2027-02-26 21:15+01', '2027-02-26 07:30+01'
FROM patients p, doctors d, departments dp
WHERE p.mrn = 'MRN-000155' AND d.rpps = '90000000011' AND dp.code = 'EMR';

-- 6. Ibuprofen 400 mg, 3 times a day, for "stay 4242" (the number read on a handwritten sheet)
INSERT INTO prescriptions (stay_id, doctor_id, drug, dose_mg, per_day)
SELECT 4242, d.doctor_id, 'ibuprofen', 400, 3 FROM doctors d WHERE d.rpps = '90000000011';

-- 7. "Allergies: (blank)" on the paper form of Inès Garnier
UPDATE patients SET allergies = '' WHERE mrn = 'MRN-000421';
