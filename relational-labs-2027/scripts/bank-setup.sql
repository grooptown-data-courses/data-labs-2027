-- Pebble Bank: the database of the pair race of Lecture 3 (transactions, S4) and of the transaction demos.
-- A FICTIONAL bank: invented customers, invented account numbers (PB-000n, not IBANs), no real data.
--
-- ONE COMMAND, from the lab folder, the lab database running (docker compose up -d --wait):
--   docker compose exec db psql -U isep -d isep -f /labs/scripts/bank-setup.sql
-- Run it again at any time to start from the same rows (it drops and recreates the database "bank";
-- close your psql sessions on "bank" first, or they are disconnected).
-- Then open one terminal per person:   docker compose exec db psql -U isep -d bank
-- Native PostgreSQL (no Docker), from the lab folder:   psql -U <your user> -d postgres -f scripts/bank-setup.sql
--
-- Teacher: everything below the \connect line is byte-identical to
-- courses materials/cours/relational-03b-2027/code-check/setup.sql (diff it after any change there).
\set ON_ERROR_STOP on
DROP DATABASE IF EXISTS bank WITH (FORCE);
CREATE DATABASE bank;
\connect bank
-- Pebble Bank demo database for the transactions story deck (work-155): a FICTIONAL bank, invented customers,
-- invented account numbers (PB-000n, not IBANs), no real data.
-- Run before EVERY scenario by two_sessions.py, so each scenario starts from the same rows.
DROP TABLE IF EXISTS payment_queue, transfers, accounts, customers CASCADE;

CREATE TABLE customers (
  customer_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name        text NOT NULL,
  email       text NOT NULL UNIQUE
);
CREATE TABLE accounts (
  account_id      integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  customer_id     integer NOT NULL REFERENCES customers,
  number          text    NOT NULL UNIQUE,                       -- invented, not an IBAN
  balance         numeric(12,2) NOT NULL DEFAULT 0,               -- euros, exact (never float for money)
  overdraft_limit numeric(12,2) NOT NULL DEFAULT 0 CHECK (overdraft_limit >= 0),
  CONSTRAINT balance_within_overdraft CHECK (balance >= -overdraft_limit)
);
CREATE TABLE transfers (
  transfer_id  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  from_account integer NOT NULL REFERENCES accounts,
  to_account   integer NOT NULL REFERENCES accounts,
  amount       numeric(12,2) NOT NULL CHECK (amount > 0),
  created_at   timestamptz NOT NULL DEFAULT now(),
  CHECK (from_account <> to_account)
);
CREATE TABLE payment_queue (                                      -- card payments waiting to be sent to the network
  payment_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  account_id integer NOT NULL REFERENCES accounts,
  payee      text    NOT NULL,
  amount     numeric(12,2) NOT NULL CHECK (amount > 0),
  status     text    NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent'))
);

INSERT INTO customers (name, email) VALUES
  ('Nadia Haddad', 'nadia.haddad@example.org'),
  ('Omar Lefèvre', 'omar.lefevre@example.org'),
  ('Inès Moreau',  'ines.moreau@example.org'),
  ('Sam Roussel',  'sam.roussel@example.org');
-- Nadia and Omar: 100 € each, no overdraft. Inès: two accounts (60 + 40 €), 200 € overdraft each, and the bank's
-- rule "the total of a customer's accounts never goes below 0" (application rule, checked by the app).
-- Sam: 20 € left, no overdraft.
INSERT INTO accounts (customer_id, number, balance, overdraft_limit) VALUES
  (1, 'PB-0001', 100.00,   0.00),
  (2, 'PB-0002', 100.00,   0.00),
  (3, 'PB-0003',  60.00, 200.00),
  (3, 'PB-0004',  40.00, 200.00),
  (4, 'PB-0005',  20.00,   0.00);
-- Three card payments waiting for the payment workers.
INSERT INTO payment_queue (account_id, payee, amount) VALUES
  (1, 'Bakery',      4.20),
  (2, 'Bookshop',   18.50),
  (3, 'Train ticket', 35.00);
VACUUM ANALYZE;
