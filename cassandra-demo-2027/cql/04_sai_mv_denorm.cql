-- Cassandra demo 2027 — step 4: Q3 "which stations are empty right now?" — 4 answers
-- Run block by block in cqlsh (docker exec -it cassdemo-n1 cqlsh).
USE velib;

-- ===== 0. The naive query is refused (bikes is not part of the primary key) =====
SELECT station_id, bikes FROM station_latest WHERE bikes = 0;

-- ===== 1. ALLOW FILTERING: it works... by reading the whole table on every node =====
SELECT station_id, bikes FROM station_latest WHERE bikes = 0 ALLOW FILTERING;
-- 200 rows: fine. 2 billion rows: a full cluster scan per screen refresh. Never in production.

-- ===== 2. SAI (Storage-Attached Index, Cassandra 5.0) =====
-- An index stored next to each SSTable on each node; supports equality AND ranges on numbers.
CREATE INDEX IF NOT EXISTS station_latest_bikes_sai ON station_latest (bikes) USING 'sai';
SELECT station_id, bikes FROM station_latest WHERE bikes = 0;
SELECT station_id, bikes, docks FROM station_latest WHERE bikes < 3 AND docks > 30;  -- error: docks has no index
-- The query above needs an index on docks too (or ALLOW FILTERING):
CREATE INDEX IF NOT EXISTS station_latest_docks_sai ON station_latest (docks) USING 'sai';
SELECT station_id, bikes, docks FROM station_latest WHERE bikes < 3 AND docks > 30;
-- Cost: without the partition key, the coordinator must ask enough replicas to cover the WHOLE
-- token ring (scatter-gather). Best when combined with the partition key, e.g.
--   SELECT ... FROM station_status_by_day WHERE station_id = ? AND day = ? AND bikes = 0
-- (indexes stay local to one partition = cheap).

-- ===== 3. Materialised view (experimental since 3.0.x, disabled by default) =====
-- Needs materialized_views_enabled: true in cassandra.yaml (done in conf/cassandra.yaml).
CREATE MATERIALIZED VIEW IF NOT EXISTS stations_by_bikes AS
    SELECT bikes, station_id, ts, docks FROM station_latest
    WHERE bikes IS NOT NULL AND station_id IS NOT NULL
    PRIMARY KEY ((bikes), station_id);
-- -> warning: "Materialized views are experimental and are not recommended for production use."
-- The view is built from the existing rows IN THE BACKGROUND: right after CREATE it can still be
-- empty (seen in a scripted run: 0 rows). Check first, on the shell:
--   docker exec cassdemo-n1 nodetool viewbuildstatus velib stations_by_bikes
--   -> "velib.stations_by_bikes has finished building"
SELECT * FROM stations_by_bikes WHERE bikes = 0;          -- one partition read: fast (16 rows)
-- Downsides: the server maintains a second table on every write (read-before-write on the base
-- table), the view can drift from the base table (no built-in fix but rebuilding it),
-- and here partition bikes = 0 is a hot partition holding every empty station.

-- ===== 4. Denormalisation by the application (the classic Cassandra answer) =====
CREATE TABLE IF NOT EXISTS stations_by_state (
    state      text,              -- 'empty' | 'ok' | 'full'
    station_id bigint,
    ts         timestamp,
    bikes      int,
    PRIMARY KEY ((state), station_id)
);
-- When a poll changes the state of a station, the application writes both tables in one
-- LOGGED BATCH (atomic: all or nothing, NOT isolated, slower; only for a few related writes):
BEGIN BATCH
  UPDATE station_latest SET bikes = 0, ts = '2026-11-17 23:10:00+0000' WHERE station_id = 6296;
  DELETE FROM stations_by_state WHERE state = 'ok' AND station_id = 6296;     -- a tombstone!
  INSERT INTO stations_by_state (state, station_id, ts, bikes)
       VALUES ('empty', 6296, '2026-11-17 23:10:00+0000', 0);
APPLY BATCH;
SELECT * FROM stations_by_state WHERE state = 'empty';
-- (1 row: the table starts empty here; in production the ingestion job writes it at every poll,
--  so it would hold all the empty stations. The point is the write path, not the content.)
-- Every state change leaves a tombstone in the 'ok' partition: same trap as step 6 if the
-- states flip often. Also a hot partition: in production, add a bucket ((state, zone), station_id).

-- ===== Clean up (keeps step 4 re-runnable) =====
DROP MATERIALIZED VIEW IF EXISTS stations_by_bikes;
DROP INDEX IF EXISTS station_latest_docks_sai;
DROP INDEX IF EXISTS station_latest_bikes_sai;
DROP TABLE IF EXISTS stations_by_state;
UPDATE station_latest SET bikes = 32, ts = '2026-11-17 22:55:02+0000' WHERE station_id = 6296;
