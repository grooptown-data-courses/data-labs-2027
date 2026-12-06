-- Lab 2 (2027), Part 2: a table big enough for an index to matter (2,000,000 employees).
-- Deterministic: setseed() fixes random(), so everybody gets exactly the same data.
-- Run: docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-big-table.sql
-- Takes about 10-30 s on a laptop; the table is about 160 MB.
\set ON_ERROR_STOP on
\timing on
DROP TABLE IF EXISTS emp_big;
CREATE TABLE emp_big (
  empno      integer PRIMARY KEY,
  manager_id integer NOT NULL,      -- 10,000 different managers: about 200 employees each
  dept_id    integer NOT NULL,      -- 50 departments
  gender     char(1) NOT NULL,      -- 'F' or 'M'
  name       text    NOT NULL,      -- a pseudonymised name (md5 of the number)
  hired_on   date    NOT NULL
);
SELECT setseed(0.2027);
INSERT INTO emp_big (empno, manager_id, dept_id, gender, name, hired_on)
SELECT g,
       1 + floor(random() * 10000)::int,
       1 + floor(random() * 50)::int,
       CASE WHEN random() < 0.5 THEN 'F' ELSE 'M' END,
       md5(g::text),
       DATE '2000-01-01' + floor(random() * 9862)::int
FROM generate_series(1, 2000000) AS g;
-- Fresh statistics and visibility map, so that every student sees the same plans.
VACUUM (ANALYZE) emp_big;
SELECT count(*) AS rows, pg_size_pretty(pg_relation_size('emp_big')) AS table_size FROM emp_big;
