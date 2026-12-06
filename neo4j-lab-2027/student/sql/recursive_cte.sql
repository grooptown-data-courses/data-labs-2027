-- Box "The same questions in PostgreSQL" — recursive CTEs vs Cypher path patterns (given, run it and compare).
-- Run from the data folder (\copy reads files relative to the current directory):
--   docker compose --profile sql up -d postgres
--   docker compose exec -w /data postgres psql -U lab -d velib -f /sql/recursive_cte.sql
\set ON_ERROR_STOP on
\timing off
SET client_min_messages = warning;

-- 1. Relational schema: what the graph model of Part 1 starts from
DROP VIEW IF EXISTS near_u;
DROP TABLE IF EXISTS near, trips, stations;
CREATE TABLE stations (
  station_id    bigint PRIMARY KEY,
  code          text NOT NULL,
  name          text NOT NULL,
  lat           double precision NOT NULL,
  lon           double precision NOT NULL,
  capacity      int NOT NULL,
  card_terminal boolean NOT NULL
);
CREATE TABLE trips (
  trip_id          int PRIMARY KEY,
  start_station_id bigint NOT NULL REFERENCES stations,
  end_station_id   bigint NOT NULL,            -- no FK on purpose: 3 rows point to an unknown station (see Part 2.5)
  started_at       timestamptz NOT NULL,
  ended_at         timestamptz NOT NULL,
  bike_type        text NOT NULL
);
\copy stations FROM 'stations.csv' WITH (FORMAT csv, HEADER true)
\copy trips FROM 'trips.csv' WITH (FORMAT csv, HEADER true)

-- 2. NEAR as a table: pairs of stations at most 400 m apart (haversine, same sphere radius as Neo4j's point.distance)
CREATE TABLE near AS
SELECT a.station_id AS a, b.station_id AS b,
       round(2 * 6378140 * asin(sqrt(
         power(sin(radians(b.lat - a.lat) / 2), 2) +
         cos(radians(a.lat)) * cos(radians(b.lat)) * power(sin(radians(b.lon - a.lon) / 2), 2)))) AS meters
FROM stations a JOIN stations b ON a.station_id < b.station_id
WHERE 2 * 6378140 * asin(sqrt(
         power(sin(radians(b.lat - a.lat) / 2), 2) +
         cos(radians(a.lat)) * cos(radians(b.lat)) * power(sin(radians(b.lon - a.lon) / 2), 2))) <= 400;
-- an undirected graph in SQL = both directions in a view
CREATE VIEW near_u AS SELECT a AS src, b AS dst, meters FROM near UNION ALL SELECT b, a, meters FROM near;
CREATE INDEX ON near (a); CREATE INDEX ON near (b);
ANALYZE;
SELECT (SELECT count(*) FROM stations) AS stations, (SELECT count(*) FROM trips) AS trips,
       (SELECT count(*) FROM near) AS near_pairs, (SELECT round(avg(meters)) FROM near) AS avg_meters;

-- 3. Cypher 4.1:  MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR]-{1,3}(b) RETURN count(DISTINCT b)
--    SQL: a recursive CTE walks one hop per iteration; the CYCLE clause (PostgreSQL 14+) stops at a repeated station.
--    Cypher gives 65, SQL 64: Cypher forbids repeating a RELATIONSHIP (trail), not a station, so a triangle
--    a -> x -> y -> a brings the start station back; the SQL below excludes it. Same 64 other stations.
WITH RECURSIVE reach (station_id, hops) AS (
    SELECT station_id, 0 FROM stations WHERE name = 'Mairie du 2ème'
  UNION ALL
    SELECT n.dst, r.hops + 1
    FROM reach r JOIN near_u n ON n.src = r.station_id
    WHERE r.hops < 3
) CYCLE station_id SET is_cycle USING path
SELECT count(DISTINCT station_id) FILTER (WHERE hops > 0 AND NOT is_cycle
         AND station_id <> (SELECT station_id FROM stations WHERE name = 'Mairie du 2ème')) AS stations_within_3_hops
FROM reach;

-- 4. Cypher 4.2:  MATCH p = SHORTEST 1 (a {name: 'Gare du Nord …'})-[:NEAR]-+(b {name: 'Gare Montparnasse …'})
--    Enumerating paths explodes (Part 4.1 table: ×10 per hop). Breadth-first search by LEVELS instead:
--    UNION (not UNION ALL) keeps each (station, level) once, so the work is bounded by stations × levels.
WITH RECURSIVE bfs (station_id, hops) AS (
    SELECT station_id, 0 FROM stations WHERE name = 'Gare du Nord - Saint-Vincent de Paul'
  UNION
    SELECT n.dst, b.hops + 1
    FROM bfs b JOIN near_u n ON n.src = b.station_id
    WHERE b.hops < 25
)
SELECT s.name AS target, min(b.hops) AS fewest_hops
FROM stations s LEFT JOIN bfs b ON b.station_id = s.station_id
WHERE s.name IN ('Gare Montparnasse - Arrivée', 'Hôpital Mondor')
GROUP BY s.name ORDER BY s.name;

-- 5. Cypher 3.4-like aggregation over the trips table: the "graph" question that SQL answers well (one join)
SELECT s1.name AS from_station, s2.name AS to_station, count(*) AS trips
FROM trips t JOIN stations s1 ON s1.station_id = t.start_station_id
             JOIN stations s2 ON s2.station_id = t.end_station_id
WHERE t.start_station_id <> t.end_station_id
GROUP BY 1, 2 ORDER BY trips DESC, 1 LIMIT 3;
