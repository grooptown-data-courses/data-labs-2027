-- Lab 1, Part 2: YOUR queries, one per question, checked by   python3 tools/check.py --lab 1
--
-- Rules: keep each "-- 2.N" line; write ONE SELECT under it, ending with ';'. The checker runs it in a
-- READ ONLY transaction (it can change nothing) and compares the number of rows and, when your SELECT has an
-- `ename` (or `empno`, `deptno` for 2.11 / 2.15) column, the set of values with the reference.
-- Tip: select `ename` (and what the question asks) so that the check is complete.
-- You can also run this file in psql:  \i /labs/my_queries/lab1.sql

-- What a filled section looks like (another question, not one of yours; without the first "--" of each line):
--   -- 2.99 Employees hired in 1981, with their department
--   SELECT ename, hiredate, deptno
--   FROM emp
--   WHERE hiredate >= DATE '1981-01-01' AND hiredate < DATE '1982-01-01';

-- 2.2 Employees whose commission is greater than their salary


-- 2.4 Employees who are CLERK or ANALYST (use IN)


-- 2.5 Employees whose name begins with M


-- 2.6 Employees whose name has an L in second position


-- 2.7 MANAGER or CLERK of department 10 with a salary above 1500


-- 2.8 Employees with no commission


-- 2.9 Employees ordered by hire date


-- 2.10 Employees ordered by job, then by decreasing salary


-- 2.11 Departments without employees (NOT EXISTS)


-- 2.12 Each employee with the name of their manager (keep the president)


-- 2.13 Employees earning more than JONES


-- 2.14 Total earnings in one column, never NULL, highest first


-- 2.15 Department numbers present in both EMP and DEPT (set operator)


-- 2.16 Employees working in CHICAGO with the same job as JONES


-- 2.17 Employees not in the same department as their manager


-- 2.18 Employees working in a department with at least one CLERK


-- 2.19 Employees of department 10 with the same job as someone in SALES


-- 2.20 Same job as JONES or a salary greater than FORD's


-- 2.21 Employees earning more than all employees of department 20: TWO queries, first with ALL, then with MAX


-- =====================================================================================================
-- Hand-in only (not checked by check.py): this file is handed in with your report, next to the PDF.
-- Paste under each line the statements you ran (they are already applied to your database: do not run
-- this part again with \i). The teacher's grader replays them on a fresh copy of the lab database.
-- =====================================================================================================

-- What a filled section looks like (another statement, not one of yours; several statements are fine):
--   -- 1.99 Add a column birthdate, in the past
--   ALTER TABLE emp ADD COLUMN birthdate date;
--   ALTER TABLE emp ADD CONSTRAINT ck_emp_birthdate CHECK (birthdate < CURRENT_DATE);

-- 1.4 Add a column mobile and a CHECK so that a mobile is 06 or 07 followed by 8 digits


-- 1.5 Re-create fk_dependent_emp with ON DELETE CASCADE


-- 1.7 Create the sequence dependents_seq starting at 8000, increment 1, no cycle


-- 3.1 Create project(projno, pname, startdate, budget) with an identity key, pname mandatory and unique, budget non-negative

