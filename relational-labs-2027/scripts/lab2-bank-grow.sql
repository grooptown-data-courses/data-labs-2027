-- Lab 2 (2027), Pebble Bank grows: January 2027 at the bank of the S4 transactions lecture.
-- A FICTIONAL bank: invented customers, invented companies, invented account numbers (PB-nnnn, not IBANs), no real
-- data. Run AFTER bank-setup.sql (its 4 customers, 5 accounts and 3 waiting payments keep their ids and balances).
-- Do not run it alone: scripts/lab2-bank.sql runs bank-setup.sql, this file, then lab2-bank-history.sql.
-- Plain SQL only (no psql command): the teacher's autograder loads it too (tools/grading/suites/lab2-2027-window.yml).
-- Deterministic: setseed() fixes random(), so every laptop gets exactly the same rows.
--
-- What it adds (counts checked at the end):
--   customers      4 + 1 clearing + 6 companies + 20,000 people          = 20,011
--   accounts       5 + 1 clearing (PB-INCOMING) + 6 companies + 20,000    = 20,012
--   transfers      January 2027: company revenue, 20,000 salaries, 4,000 transfers between people, the deck accounts
--   card_payments  January 2027 (the current month): the deck accounts' payments by hand, 6,000 generated, 3 bursts
--                  + 1 copied card (6,039 rows)
--   payment_queue  3 (deck) + 7 waiting payments = 10
--   view movements = every card payment and transfer of an account, signed (+ credit, - debit)
-- Every balance = the sum of its account's movements (accounts were opened on 2 January 2027, at 0).

SET client_min_messages = warning;
DO $seed$ BEGIN PERFORM setseed(0.2027); END $seed$;   -- fixes random() for this session

-- ------------------------------------------------------------------------------------------------ customers
INSERT INTO customers (name, email) VALUES
  ('Pebble Bank · incoming payments', 'clearing@pebble-bank.example.org');          -- customer 5
INSERT INTO customers (name, email) VALUES                                          -- customers 6-11: employers
  ('Atelier Lumen SAS',        'payroll@lumen.example.org'),
  ('Brasserie du Canal SARL',  'payroll@canal.example.org'),
  ('Cobalt Robotics SA',       'payroll@cobalt.example.org'),
  ('Dune Logistics SAS',       'payroll@dune.example.org'),
  ('Écume Studio SAS',         'payroll@ecume.example.org'),
  ('Fjord Health Clinic',      'payroll@fjord.example.org');

-- 20,000 people (customers 12-20011): invented names, unique e-mails
CREATE TEMP TABLE first_names (i int PRIMARY KEY, n text);
INSERT INTO first_names SELECT row_number() OVER (), n FROM unnest(ARRAY[
  'Adam','Alice','Amine','Anna','Baptiste','Camille','Chloé','Clément','Daniel','Eva','Fatou','Gabriel','Hana','Hugo',
  'Inaya','Jade','Jules','Karim','Léa','Lina','Louis','Lucas','Maël','Manon','Maya','Mehdi','Nina','Noah','Océane',
  'Paul','Rayan','Rose','Sacha','Sofia','Théo','Valentin','Yanis','Yasmine','Zoé','Élise']) AS n;
CREATE TEMP TABLE last_names (i int PRIMARY KEY, n text);
INSERT INTO last_names SELECT row_number() OVER (), n FROM unnest(ARRAY[
  'Arnaud','Benali','Blanc','Bonnet','Caron','Chevalier','Colin','Da Silva','Denis','Diallo','Dupuis','Fabre','Faure',
  'Fontaine','Garcia','Gauthier','Girard','Guerin','Henry','Joly','Kone','Lacroix','Lambert','Lemaire','Lopez','Marchand',
  'Martinez','Mercier','Meyer','Nguyen','Perrin','Picard','Renaud','Rey','Robin','Rolland','Simon','Traore','Vidal',
  'Weber']) AS n;
INSERT INTO customers (name, email)
SELECT f.n || ' ' || l.n,
       lower(translate(f.n || '.' || replace(l.n, ' ', ''), 'éèëÉ', 'eeeE')) || '.' || g || '@example.org'
FROM (SELECT g, 1 + floor(random() * 40)::int AS fi, 1 + floor(random() * 40)::int AS li
      FROM generate_series(1, 20000) AS g) s
JOIN first_names f ON f.i = s.fi
JOIN last_names  l ON l.i = s.li
ORDER BY g;

-- ------------------------------------------------------------------------------------------------ accounts
-- account 6 = PB-INCOMING: money that arrives from other banks lands here first (a clearing account). It can go very
-- negative: it stands for "the rest of the world", so its overdraft limit is huge. Accounts 7-12 = the employers.
INSERT INTO accounts (customer_id, number, balance, overdraft_limit) VALUES (5, 'PB-INCOMING', 0, 9000000000.00);
INSERT INTO accounts (customer_id, number, balance, overdraft_limit)
SELECT c, 'PB-' || lpad((c + 1)::text, greatest(4, length((c + 1)::text)), '0'), 0, 50000.00 FROM generate_series(6, 11) AS c;
-- accounts 13-20012: one current account per person, 0 to 500 € of overdraft
INSERT INTO accounts (customer_id, number, balance, overdraft_limit)
SELECT c, 'PB-' || lpad((c + 1)::text, greatest(4, length((c + 1)::text)), '0'), 0, (ARRAY[0, 100, 200, 500])[1 + floor(random() * 4)::int]
FROM generate_series(12, 20011) AS c ORDER BY c;

-- ------------------------------------------------------------------------------------------------ transfers
-- 1. The deck accounts' January, written by hand (their balances stay 100 / 100 / 60 / 40 / 20 €, as in S4).
INSERT INTO transfers (from_account, to_account, amount, created_at) VALUES
  (6, 1, 260.00, '2027-01-02 09:00:00 Europe/Paris'),     -- Nadia: money from her parents' bank
  (6, 2, 200.00, '2027-01-02 10:00:00 Europe/Paris'),     -- Omar
  (6, 3, 300.00, '2027-01-02 11:00:00 Europe/Paris'),     -- Inès, current account
  (6, 4, 120.00, '2027-01-02 11:05:00 Europe/Paris'),     -- Inès, second account
  (6, 5,  80.00, '2027-01-02 12:00:00 Europe/Paris'),     -- Sam
  (1, 2,  15.00, '2027-01-10 20:40:00 Europe/Paris');     -- Nadia pays Omar back for a dinner
-- 2. Each employer receives its January revenue from other banks (1.25 x its payroll), on 2 January. The staff list
--    (who works where, for which salary) is drawn first, so that the revenue can be computed from it.
CREATE TEMP TABLE staff AS
SELECT a.account_id, 7 + floor(random() * 6)::int AS employer,
       round((1600 + random() * 2400)::numeric, 2) AS salary,
       floor(random() * 3)::int AS pay_day
FROM accounts a WHERE a.account_id BETWEEN 13 AND 20012 ORDER BY a.account_id;
INSERT INTO transfers (from_account, to_account, amount, created_at)
SELECT 6, e.employer, round(sum(e.salary) * 1.25, -2), '2027-01-02 08:00:00 Europe/Paris'
FROM staff e GROUP BY e.employer ORDER BY e.employer;
-- 3. 20,000 salaries: on 28, 29 or 30 January at 06:00, from the employer's account.
INSERT INTO transfers (from_account, to_account, amount, created_at)
SELECT employer, account_id, salary,
       TIMESTAMPTZ '2027-01-28 06:00:00 Europe/Paris' + pay_day * interval '1 day'
FROM staff ORDER BY account_id;
-- 4. 4,000 transfers between people (5 to 150 €), sent after the sender's salary.
INSERT INTO transfers (from_account, to_account, amount, created_at)
SELECT f, CASE WHEN t >= f THEN t + 1 ELSE t END, amount,
       TIMESTAMPTZ '2027-01-30 08:00:00 Europe/Paris' + floor(random() * 136800) * interval '1 second'
FROM (SELECT 13 + floor(random() * 20000)::int AS f, 13 + floor(random() * 19999)::int AS t,
             round((5 + random() * 145)::numeric, 2) AS amount
      FROM generate_series(1, 4000)) s;

-- ------------------------------------------------------------------------------------------------ card payments
-- Card payments already SENT to the card network (payment_queue holds the ones still waiting). One payee = one
-- category. January 2027 only: the 2026 archive is the big table card_history (lab2-bank-history.sql).
CREATE TABLE card_payments (
  payment_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  account_id integer NOT NULL REFERENCES accounts,
  paid_at    timestamptz NOT NULL,
  payee      text    NOT NULL,
  category   text    NOT NULL,                                     -- groceries, transport, leisure, restaurants...
  channel    text    NOT NULL CHECK (channel IN ('chip', 'contactless', 'online')),
  amount     numeric(10,2) NOT NULL CHECK (amount > 0)             -- euros, always positive (a debit)
);
-- 1. The deck accounts, by hand.
INSERT INTO card_payments (account_id, paid_at, payee, category, channel, amount) VALUES
  -- Nadia, PB-0001: 260 in, 15 to Omar, 145 of card payments -> 100.00
  (1, '2027-01-03 12:31:00 Europe/Paris', 'Bakery',            'groceries',   'contactless',  4.20),
  (1, '2027-01-05 18:02:00 Europe/Paris', 'Bookshop',          'leisure',     'chip',        32.90),
  (1, '2027-01-08 08:15:00 Europe/Paris', 'Train ticket',      'transport',   'online',      23.00),
  (1, '2027-01-15 13:05:00 Europe/Paris', 'Supermarket',       'groceries',   'chip',        41.37),
  (1, '2027-01-20 19:30:00 Europe/Paris', 'Cinema',            'leisure',     'contactless',  9.50),
  (1, '2027-01-24 11:00:00 Europe/Paris', 'Pharmacy',          'health',      'contactless', 12.80),
  (1, '2027-01-31 00:00:00 Europe/Paris', 'Phone plan',        'bills',       'online',       9.99),   -- two monthly
  (1, '2027-01-31 00:00:00 Europe/Paris', 'Streaming service', 'leisure',     'online',      11.24),   -- subscriptions, same second
  -- Omar, PB-0002: 200 + 15 in, 115 of card payments -> 100.00
  (2, '2027-01-04 19:10:00 Europe/Paris', 'Supermarket',       'groceries',   'chip',        38.60),
  (2, '2027-01-06 07:45:00 Europe/Paris', 'Gym',               'leisure',     'online',      29.90),
  (2, '2027-01-10 20:35:00 Europe/Paris', 'Restaurant',        'restaurants', 'contactless', 46.50),
  -- Inès, PB-0003: 300 in, 240 of card payments -> 60.00
  (3, '2027-01-03 10:12:00 Europe/Paris', 'Supermarket',       'groceries',   'chip',        52.30),
  (3, '2027-01-04 08:01:00 Europe/Paris', 'Metro ticket',      'transport',   'contactless',  2.15),
  (3, '2027-01-04 18:22:00 Europe/Paris', 'Metro ticket',      'transport',   'contactless',  2.15),
  (3, '2027-01-07 12:40:00 Europe/Paris', 'Organic grocer',    'groceries',   'contactless', 27.45),
  (3, '2027-01-09 21:05:00 Europe/Paris', 'Concert hall',      'leisure',     'online',      24.00),
  (3, '2027-01-12 17:30:00 Europe/Paris', 'Pharmacy',          'health',      'chip',        41.30),
  (3, '2027-01-14 18:48:00 Europe/Paris', 'Supermarket',       'groceries',   'chip',        33.10),
  (3, '2027-01-16 09:15:00 Europe/Paris', 'Train ticket',      'transport',   'online',      35.00),
  (3, '2027-01-18 20:10:00 Europe/Paris', 'Cinema',            'leisure',     'contactless', 12.50),
  (3, '2027-01-22 08:55:00 Europe/Paris', 'Corner shop',       'groceries',   'contactless', 10.05),
  -- Inès, PB-0004: 120 in, 80 of card payments -> 40.00
  (4, '2027-01-11 13:20:00 Europe/Paris', 'Organic grocer',    'groceries',   'contactless', 27.45),   -- same amount
  (4, '2027-01-19 22:00:00 Europe/Paris', 'Streaming service', 'leisure',     'online',      30.00),   -- as on PB-0003
  (4, '2027-01-25 07:30:00 Europe/Paris', 'Fuel station',      'transport',   'chip',        22.55),
  -- Sam, PB-0005: 80 in, 60 of card payments -> 20.00 (the 20 € of the S4 race)
  (5, '2027-01-05 08:10:00 Europe/Paris', 'Bakery',            'groceries',   'contactless',  3.10),
  (5, '2027-01-13 19:00:00 Europe/Paris', 'Supermarket',       'groceries',   'chip',        26.90),
  (5, '2027-01-31 00:00:00 Europe/Paris', 'Phone plan',        'bills',       'online',      30.00);

-- 2. Payees of the generated payments: payee, category, typical amount (€). Repeated rows weight the draw.
CREATE TEMP TABLE payees (i int PRIMARY KEY, payee text, category text, typical numeric);
INSERT INTO payees SELECT row_number() OVER (), p, c, t FROM (VALUES
  ('Supermarket','groceries',45), ('Supermarket','groceries',45), ('Supermarket','groceries',45),
  ('Organic grocer','groceries',30), ('Corner shop','groceries',12), ('Bakery','groceries',6), ('Bakery','groceries',6),
  ('Metro ticket','transport',2.15), ('Train ticket','transport',40), ('Fuel station','transport',55),
  ('Bike sharing','transport',3), ('Cinema','leisure',11), ('Concert hall','leisure',38), ('Bookshop','leisure',22),
  ('Streaming service','leisure',12), ('Gym','leisure',30), ('Restaurant','restaurants',35), ('Café','restaurants',5),
  ('Café','restaurants',5), ('Food delivery','restaurants',24), ('Pharmacy','health',18), ('Dentist','health',60),
  ('Phone plan','bills',20), ('Electricity','bills',70), ('Internet box','bills',30), ('Clothing store','shopping',48),
  ('Electronics store','shopping',120), ('Online marketplace','shopping',35)) AS v(p, c, t);
-- 3. 6,000 payments of January for 1,000 people (accounts 13-1012), at random seconds of January 2027.
INSERT INTO card_payments (account_id, paid_at, payee, category, channel, amount)
SELECT s.account_id, s.paid_at, p.payee, p.category,
       CASE WHEN p.category = 'bills' OR s.r < 0.20 THEN 'online' WHEN s.r < 0.45 THEN 'chip' ELSE 'contactless' END,
       greatest(0.50, round(p.typical * (0.4 + s.r2 * 1.2)::numeric, 2))
FROM (SELECT g, 13 + floor(random() * 1000)::int AS account_id,
             TIMESTAMPTZ '2027-01-02 07:00:00 Europe/Paris' + floor(random() * 2534400) * interval '1 second' AS paid_at,
             1 + floor(random() * 28)::int AS pi, random() AS r, random() AS r2
      FROM generate_series(1, 6000) AS g) s
JOIN payees p ON p.i = s.pi
ORDER BY s.paid_at, s.g;
-- 4. Three CARD-TESTING bursts (a fraud pattern: a stolen card number is tried with tiny online payments, a few
--    seconds apart, then used for one big purchase). Night of 17 to 18 January.
INSERT INTO card_payments (account_id, paid_at, payee, category, channel, amount) VALUES
  (713,  '2027-01-18 03:12:05 Europe/Paris', 'Online marketplace', 'shopping', 'online',   1.00),
  (713,  '2027-01-18 03:12:41 Europe/Paris', 'Online marketplace', 'shopping', 'online',   1.00),
  (713,  '2027-01-18 03:13:20 Europe/Paris', 'Online marketplace', 'shopping', 'online',   2.00),
  (713,  '2027-01-18 03:15:02 Europe/Paris', 'Electronics store',  'shopping', 'online', 389.00),
  (2048, '2027-01-18 03:40:10 Europe/Paris', 'Streaming service',  'leisure',  'online',   0.99),
  (2048, '2027-01-18 03:40:52 Europe/Paris', 'Streaming service',  'leisure',  'online',   0.99),
  (2048, '2027-01-18 03:41:30 Europe/Paris', 'Electronics store',  'shopping', 'online', 412.50),
  (9001, '2027-01-17 23:58:31 Europe/Paris', 'Food delivery',      'restaurants', 'online', 1.50),
  (9001, '2027-01-17 23:59:15 Europe/Paris', 'Food delivery',      'restaurants', 'online', 1.50),
  (9001, '2027-01-18 00:00:02 Europe/Paris', 'Online marketplace', 'shopping', 'online', 275.00);
-- 5. A COPIED card (ids 6038-6039): the card is read at a shop terminal, and 45 s later the same card pays online,
--    far from the shop. Only the gap to the PREVIOUS payment of ANY channel shows it: the online payment is the
--    first online one of this account, so a query that keeps only online rows before LAG misses it.
INSERT INTO card_payments (account_id, paid_at, payee, category, channel, amount) VALUES
  (4321, '2027-01-19 23:12:10 Europe/Paris', 'Tabac de la Gare',   'shopping', 'contactless', 12.40),
  (4321, '2027-01-19 23:12:55 Europe/Paris', 'Online marketplace', 'shopping', 'online',     318.00);

-- ------------------------------------------------------------------------------------------------ payment queue
INSERT INTO payment_queue (account_id, payee, amount)                -- 7 more payments waiting (ids 4-10)
SELECT 13 + floor(random() * 20000)::int, p.payee, round(p.typical, 2)
FROM generate_series(1, 7) AS g JOIN payees p ON p.i = 1 + (g * 3) % 28 ORDER BY g;

-- ------------------------------------------------------------------------------------------------ movements
-- One line per money movement of an account: a card payment (debit), a transfer sent (debit), a transfer received
-- (credit). kind + ref_id say where the line comes from (ref_id = payment_id or transfer_id).
CREATE VIEW movements AS
SELECT c.account_id, c.paid_at AS booked_at, 'card'::text AS kind, c.payment_id AS ref_id, c.payee AS label,
       -c.amount AS amount
FROM card_payments c
UNION ALL
SELECT t.from_account, t.created_at, 'transfer out', t.transfer_id, 'to ' || a.number, -t.amount
FROM transfers t JOIN accounts a ON a.account_id = t.to_account
UNION ALL
SELECT t.to_account, t.created_at, 'transfer in', t.transfer_id, 'from ' || a.number, t.amount
FROM transfers t JOIN accounts a ON a.account_id = t.from_account;

-- Balances = the sum of the movements, for every account created here (the deck accounts already hold theirs).
UPDATE accounts a SET balance = m.total
FROM (SELECT account_id, sum(amount) AS total FROM movements GROUP BY account_id) m
WHERE a.account_id = m.account_id AND a.account_id >= 6;

-- ------------------------------------------------------------------------------------------------ checks
DO $check$
DECLARE bad text;
BEGIN
  SELECT string_agg(a.number || ' ' || a.balance || ' <> ' || coalesce(m.total, 0), ', ') INTO bad
  FROM accounts a LEFT JOIN (SELECT account_id, sum(amount) AS total FROM movements GROUP BY account_id) m
       ON m.account_id = a.account_id
  WHERE a.balance <> coalesce(m.total, 0);
  IF bad IS NOT NULL THEN RAISE EXCEPTION 'balance <> sum of movements: %', bad; END IF;
  IF (SELECT count(*) FROM customers) <> 20011 OR (SELECT count(*) FROM accounts) <> 20012
     OR (SELECT count(*) FROM payment_queue) <> 10 THEN
    RAISE EXCEPTION 'unexpected counts: % customers, % accounts', (SELECT count(*) FROM customers),
      (SELECT count(*) FROM accounts);
  END IF;
  IF (SELECT max(transfer_id) FROM transfers) <> 24012 THEN     -- scripts/lab2-tx-reset.sql relies on it
    RAISE EXCEPTION 'unexpected last transfer_id %', (SELECT max(transfer_id) FROM transfers);
  END IF;
END
$check$;
DROP TABLE first_names, last_names, staff, payees;
