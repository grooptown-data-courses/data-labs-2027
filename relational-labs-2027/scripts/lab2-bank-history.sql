-- Lab 2 (2027), Part 2: card_history = Pebble Bank's card payments of 2026, imported from the old system when the
-- accounts moved to the new one on 2 January 2027. 2,000,000 rows, about 170 MB: bigger than the 128 MB of
-- PostgreSQL's page cache (shared_buffers), so an index really matters (Part 2) and a full read really costs.
-- Why 2 million: with fewer rows the whole table fits in memory and a sequential scan of it takes a few ms, so an
-- index changes nothing you can see; with 2 M rows a full read is ~20,000 pages and ~50-100 ms, an index lookup of
-- one account (about 100 rows) a few pages and well under 1 ms: a factor you measure, not a rounding error.
-- Run by scripts/lab2-bank.sql (after lab2-bank-grow.sql). Plain SQL, deterministic (setseed).
-- The rows arrive in time order (as payments do), so the ~100 rows of one account are spread over ~100 pages.
SET client_min_messages = warning;
DO $seed$ BEGIN PERFORM setseed(0.4242); END $seed$;   -- fixes random() for this session
CREATE TABLE card_history (
  payment_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  account_id integer NOT NULL REFERENCES accounts,
  paid_at    timestamptz NOT NULL,
  payee      text    NOT NULL,
  category   text    NOT NULL,
  channel    text    NOT NULL CHECK (channel IN ('chip', 'contactless', 'online')),
  amount     numeric(10,2) NOT NULL CHECK (amount > 0)
);
CREATE TEMP TABLE payees_2026 (i int PRIMARY KEY, payee text, category text, typical numeric);
INSERT INTO payees_2026 SELECT row_number() OVER (), p, c, t FROM (VALUES
  ('Supermarket','groceries',45), ('Supermarket','groceries',45), ('Supermarket','groceries',45),
  ('Organic grocer','groceries',30), ('Corner shop','groceries',12), ('Bakery','groceries',6), ('Bakery','groceries',6),
  ('Metro ticket','transport',2.15), ('Train ticket','transport',40), ('Fuel station','transport',55),
  ('Bike sharing','transport',3), ('Cinema','leisure',11), ('Concert hall','leisure',38), ('Bookshop','leisure',22),
  ('Streaming service','leisure',12), ('Gym','leisure',30), ('Restaurant','restaurants',35), ('Café','restaurants',5),
  ('Café','restaurants',5), ('Food delivery','restaurants',24), ('Pharmacy','health',18), ('Dentist','health',60),
  ('Phone plan','bills',20), ('Electricity','bills',70), ('Internet box','bills',30), ('Clothing store','shopping',48),
  ('Electronics store','shopping',120), ('Online marketplace','shopping',35)) AS v(p, c, t);
-- One payment every 15.768 s of 2026 (+ 0-9 s), for a random person (accounts 13-20012).
INSERT INTO card_history (account_id, paid_at, payee, category, channel, amount)
SELECT s.account_id, s.paid_at, p.payee, p.category,
       CASE WHEN p.category = 'bills' OR s.r < 0.20 THEN 'online' WHEN s.r < 0.45 THEN 'chip' ELSE 'contactless' END,
       greatest(0.50, round(p.typical * (0.4 + s.r2 * 1.2)::numeric, 2))
FROM (SELECT g, 13 + floor(random() * 20000)::int AS account_id,
             TIMESTAMPTZ '2026-01-01 00:00:00 Europe/Paris' + (g - 1) * interval '15.768 seconds'
               + floor(random() * 10) * interval '1 second' AS paid_at,
             1 + floor(random() * 28)::int AS pi, random() AS r, random() AS r2
      FROM generate_series(1, 2000000) AS g) s
JOIN payees_2026 p ON p.i = s.pi
ORDER BY s.g;
DROP TABLE payees_2026;
