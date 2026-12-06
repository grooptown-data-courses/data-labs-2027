-- Cassandra demo 2027 — step 1: keyspace and query-first tables (Apache Cassandra 5.0.9)
-- Run: docker exec -it cassdemo-n1 cqlsh -f /demo/cql/01_schema.cql
--
-- The application questions come FIRST (Chebotko method, lecture):
--   Q1  What is the state of station S right now?
--   Q2  History of station S on day D, newest first (a chart for the app).
--   Q3  Which stations are empty right now? (the "find the bikes" screen) -> step 4
--   Q4  The 5 stations nearest to me                                     -> step 7
-- One table per query family; data is duplicated on purpose (no JOIN in Cassandra).

-- Replication: NetworkTopologyStrategy even with a single data centre ('paris' = CASSANDRA_DC
-- in docker-compose.yml). SimpleStrategy is for tests only: it ignores data centres and racks.
CREATE KEYSPACE IF NOT EXISTS velib
  WITH replication = {'class': 'NetworkTopologyStrategy', 'paris': 3};

USE velib;

-- Reference data: one partition per station.
CREATE TABLE IF NOT EXISTS stations (
    station_id   bigint PRIMARY KEY,
    station_code text,
    name         text,
    lat          double,
    lon          double,
    capacity     int,
    location     vector<float, 2>          -- [lat, lon], used by the vector search of step 7
);

-- Q1 + Q2: the time series. Partition key = (station_id, day): a "bucket" per station and per day
-- keeps every partition small and bounded (288 polls of 5 min per day). With station_id alone,
-- a partition would grow forever (unbounded partition = the classic Cassandra anti-pattern).
-- Clustering key ts DESC: rows are stored newest first inside the partition, so
-- "latest" = LIMIT 1 and a time range = a contiguous slice on disk.
CREATE TABLE IF NOT EXISTS station_status_by_day (
    station_id  bigint,
    day         date,
    ts          timestamp,
    bikes       int,
    mechanical  int,
    ebikes      int,
    docks       int,
    is_renting  boolean,
    PRIMARY KEY ((station_id, day), ts)
) WITH CLUSTERING ORDER BY (ts DESC)
  AND default_time_to_live = 2592000       -- keep 30 days of history, then rows expire (step 6)
  AND comment = 'Q1, Q2: status history of a station, one partition per station and day';

-- Q3 needs "the current state of every station": one row per station, overwritten at each poll
-- (an INSERT is an upsert). Step 4 compares 4 ways to answer "which stations are empty?".
CREATE TABLE IF NOT EXISTS station_latest (
    station_id  bigint PRIMARY KEY,
    day         date,
    ts          timestamp,
    bikes       int,
    mechanical  int,
    ebikes      int,
    docks       int,
    is_renting  boolean
) WITH comment = 'Current state of each station (last poll), upserted at every poll';

DESCRIBE TABLE station_status_by_day;
