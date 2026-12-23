-- Lab 2 (2027): build the Pebble Bank database "bank" of the whole lab, in one command (about 30 s to 2 min).
-- A FICTIONAL bank: invented customers and companies, invented account numbers (PB-nnnn, not IBANs), no real data.
--
-- From the labs-2027 folder, the lab database running (docker compose up -d --wait):
--   docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql
-- Native PostgreSQL (no Docker), from the labs-2027 folder:   psql -U <your user> -d postgres -f scripts/lab2-bank.sql
--
-- It DROPS and rebuilds the database "bank" (close your psql sessions on it first, or they are disconnected):
--   1. scripts/bank-setup.sql      = the Pebble Bank of the S4 lecture: 4 customers, 5 accounts PB-0001..PB-0005,
--                                     3 waiting card payments (same ids and balances as the lecture's timelines)
--   2. scripts/lab2-bank-grow.sql  = January 2027: 20,000 more customers, companies, salaries, card payments, the
--                                     view movements (Part 1)
--   3. scripts/lab2-bank-history.sql = card_history, the 2,000,000 card payments of 2026 (Part 2)
-- Deterministic (setseed): every laptop gets exactly the same rows.
-- Between two transaction experiments of Part 4, reset only the lecture's rows (1 s): scripts/lab2-tx-reset.sql.
\set ON_ERROR_STOP on
\timing off
\ir bank-setup.sql
\set ON_ERROR_STOP on
ALTER DATABASE bank SET timezone TO 'Europe/Paris';
SET timezone TO 'Europe/Paris';
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;     -- per-query statistics, used in Part 2 (preloaded by Docker)
\echo 'January 2027 (customers, transfers, card payments)...'
\ir lab2-bank-grow.sql
\echo 'card_history: 2,000,000 payments of 2026 (the long part)...'
\ir lab2-bank-history.sql
\echo 'statistics and visibility map (VACUUM ANALYZE)...'
VACUUM (ANALYZE);
SELECT (SELECT count(*) FROM customers) AS customers, (SELECT count(*) FROM accounts) AS accounts,
       (SELECT count(*) FROM card_payments) AS card_payments,
       (SELECT count(*) FROM card_history) AS card_history,
       pg_size_pretty(pg_relation_size('card_history')) AS history_size;
\unset ON_ERROR_STOP
