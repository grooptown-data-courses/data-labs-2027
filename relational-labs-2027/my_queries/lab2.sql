-- Lab 2, Part 1: YOUR window-function queries, checked by   python3 tools/check.py --lab 2
-- Same rules as my_queries/lab1.sql: keep each "-- 1.N" line, one SELECT ending with ';', select `ename`.

-- What a filled section looks like (another question, not one of yours; without the first "--" of each line):
--   -- 1.99 Rank of each employee by salary in the whole company
--   SELECT ename, sal, DENSE_RANK() OVER (ORDER BY sal DESC) AS salary_rank
--   FROM emp
--   ORDER BY salary_rank, ename;

-- 1.2 The 2 employees of each department who arrived latest (sub-query + ROW_NUMBER)


-- 1.3 Each employee's share of their department's payroll, in % with 1 decimal (no GROUP BY)


-- 1.4 LAG: the person hired just before each employee, and the number of days in between

