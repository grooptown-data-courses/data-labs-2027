-- Runs once, on the very first start of the container (empty volume).
-- The database "isep" starts EMPTY on purpose: in Lab 1 you create the tables yourself.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;   -- used in Lab 2 (query statistics)
