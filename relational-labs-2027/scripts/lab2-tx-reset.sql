-- Lab 2 (2027), Part 4: put the rows of the S4 lecture back as they were, before EACH two-session experiment (1 s).
-- Balances PB-0001..PB-0005 = 100 / 100 / 60 / 40 / 20 €, the 10 waiting payments pending again, transfers you made
-- removed. Both sessions must be idle (no open transaction), or this waits for them.
-- Run, in any terminal:   \i /labs/scripts/lab2-tx-reset.sql
-- (shell:  docker compose exec db psql -U isep -d bank -f /labs/scripts/lab2-tx-reset.sql)
-- The 2026 history and January 2027 are not touched. To rebuild everything: scripts/lab2-bank.sql.
\set ON_ERROR_STOP on
SET lock_timeout = '5s';
BEGIN;
UPDATE accounts a SET balance = v.balance
FROM (VALUES (1, 100.00), (2, 100.00), (3, 60.00), (4, 40.00), (5, 20.00)) AS v(account_id, balance)
WHERE a.account_id = v.account_id AND a.balance <> v.balance;
DELETE FROM transfers WHERE transfer_id > 24012;          -- 24,012 = the last transfer of lab2-bank-grow.sql
DELETE FROM payment_queue WHERE payment_id > 10;
UPDATE payment_queue SET status = 'pending' WHERE status <> 'pending';
COMMIT;
RESET lock_timeout;
SELECT string_agg(number || ' ' || balance, ' · ' ORDER BY account_id) AS lecture_accounts,
       (SELECT count(*) FROM payment_queue WHERE status = 'pending') AS pending
FROM accounts WHERE account_id <= 5;
\unset ON_ERROR_STOP
