-- Lab 2 (2027): rebuild the EMP/DEPT database of Lab 1 in a clean, corrected state.
-- Use it at the start of Lab 2 (or whenever you broke your tables). It DELETES the Lab 1 tables.
-- Run: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-reset.sql
\set ON_ERROR_STOP on
SET client_min_messages = warning;
DROP VIEW  IF EXISTS sales_staff;
DROP TABLE IF EXISTS project_emp, project, dependents, bonus, salgrade, emp, dept CASCADE;
DROP SEQUENCE IF EXISTS dependents_seq;
\i /labs/scripts/creation.sql
ALTER TABLE emp ALTER COLUMN mgr DROP NOT NULL;      -- the Lab 1 fix (question 1.6)
\i /labs/scripts/insert.sql
SELECT (SELECT count(*) FROM dept) AS depts, (SELECT count(*) FROM emp) AS emps;   -- expected: 4 | 14
