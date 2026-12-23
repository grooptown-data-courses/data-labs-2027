-- Lab 2 (Pebble Bank), Part 1: YOUR window-function queries, checked by
--   python3 tools/check.py --lab 2
--
-- Rules: keep each "-- 1.N" line as it is; write ONE SELECT under it, ending with ';'. The checker runs it in a
-- READ ONLY transaction of the database `bank` (it can change nothing) and compares the number of rows, the key
-- column (payment_id or customer_id) and the named value columns with the reference. Select the columns each
-- question names, with the same names (use AS).
-- You can also run this file in psql, connected to bank:  \i /labs/my_queries/lab2.sql

-- What a filled section looks like (another question, not one of yours; without the first "--" of each line):
--   -- 1.99 The 5 biggest card payments of January, ranked, ties share a rank (columns: payment_id, amount, amount_rank)
--   SELECT payment_id, amount, amount_rank
--   FROM (SELECT payment_id, amount,
--                DENSE_RANK() OVER (ORDER BY amount DESC) AS amount_rank   -- 1, 2, 2, 3: no gap after a tie
--         FROM card_payments) t
--   WHERE amount_rank <= 5                                                 -- filter outside: rank exists only there
--   ORDER BY amount_rank, payment_id;

-- 1.2 Inès Moreau's 3 biggest card payments in each category, both accounts together (columns: payment_id, category, payee, amount)


-- 1.3 The six employers ranked by January payroll, with their share of all salaries in % with 1 decimal
--     (columns: customer_id, name, employees, payroll, payroll_rank, share_pct)


-- 1.4 Card testing: online payments made less than 120 seconds after the previous card payment of the same account
--     (columns: payment_id, account_id, paid_at, payee, amount, gap_seconds)

