-- Cassandra demo 2027 — step 3: query-first in action (what works, what Cassandra refuses)
-- Run: docker exec -it cassdemo-n1 cqlsh -f /demo/cql/03_queries.cql
-- Demo station: 476183970 = "Gare de l'Est - Place du 11 Novembre 1918" (empty at the last poll).
-- Times are stored and displayed in UTC (Paris = UTC+1 in November).
USE velib;

-- Q1: state right now = first row of today's partition (clustering order ts DESC).
SELECT ts, bikes, mechanical, ebikes, docks
  FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-17'
 LIMIT 1;

-- Q2: history of the evening rush (17:00-19:00 Paris time), newest first: one partition, one slice.
SELECT ts, bikes, docks
  FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-17'
   AND ts >= '2026-11-17 16:00:00+0000' AND ts < '2026-11-17 18:00:00+0000';

-- Reversing the clustering order inside a partition is allowed (read backwards).
SELECT ts, bikes FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-17'
 ORDER BY ts ASC LIMIT 3;

-- Where does this partition live? token() = Murmur3 hash of the partition key = position on the ring.
-- (Then on the shell: nodetool getendpoints velib station_status_by_day 476183970:2026-11-17)
SELECT token(station_id, day) AS ring_position, station_id, day
  FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-17' LIMIT 1;

-- GROUP BY exists since Cassandra 3.10, but only on the primary key, in key order.
SELECT station_id, day, min(bikes) AS min_bikes, max(bikes) AS max_bikes, count(*) AS polls
  FROM station_status_by_day
 WHERE station_id = 476183970 AND day IN ('2026-11-16', '2026-11-17')
 GROUP BY station_id, day;

-- Upsert: the CSV holds 12 duplicate polls per station (feed retries) but a primary key is unique:
-- the second INSERT overwrote the first. Compare with: grep -c '^476183970,2026-11-16' data/station_status.csv
SELECT count(*) AS rows_in_partition
  FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-16';

-- ---------- What Cassandra refuses (each line below ends with an error, on purpose) ----------

-- (a) Incomplete partition key: Cassandra cannot compute the token, so it would have to ask every node.
SELECT * FROM station_status_by_day WHERE station_id = 476183970;

-- (b) Filter on a regular column: same, it would scan the whole table.
SELECT station_id, ts FROM station_status_by_day WHERE bikes = 0;

-- (c) Sort on a regular column: rows are only stored sorted by the clustering key.
SELECT ts, bikes FROM station_status_by_day
 WHERE station_id = 476183970 AND day = '2026-11-17' ORDER BY bikes;

-- (d) No JOIN at all: the station name must be fetched with a 2nd query, or denormalised.
SELECT s.name, h.bikes FROM stations s JOIN station_status_by_day h ON s.station_id = h.station_id;
