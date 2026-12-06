-- Cassandra demo 2027 — step 6: TTL and tombstones
-- Paste block by block in cqlsh (docker exec -it cassdemo-n1 cqlsh): blocks B and D need a wait.
USE velib;

-- ===== Block A: a TTL on each write (alerts that expire by themselves) =====
CREATE TABLE IF NOT EXISTS alerts_by_day (
    day        date,
    ts         timestamp,
    station_id bigint,
    message    text,
    PRIMARY KEY ((day), ts, station_id)
) WITH CLUSTERING ORDER BY (ts DESC, station_id ASC)
  AND default_time_to_live = 120;          -- every row lives 2 minutes unless the write says otherwise

INSERT INTO alerts_by_day (day, ts, station_id, message)
VALUES ('2026-11-17', '2026-11-17 22:55:02+0000', 476183970, 'Gare de l''Est: no bike left');
INSERT INTO alerts_by_day (day, ts, station_id, message)
VALUES ('2026-11-17', '2026-11-17 22:55:02+0000', 15309674, 'Square Montholon: no bike left')
USING TTL 20;                               -- this one overrides the table default

SELECT station_id, message, TTL(message) AS ttl_s, WRITETIME(message) AS written_us
  FROM alerts_by_day WHERE day = '2026-11-17';

-- ===== Block B: wait 20 s, then =====
SELECT station_id, message, TTL(message) AS ttl_s FROM alerts_by_day WHERE day = '2026-11-17';
-- -> one row left. The expired row is NOT erased: it became a tombstone (a marker "deleted at t")
--    that every read of this partition must skip, until compaction purges it after gc_grace_seconds.

-- ===== Block C: the queue anti-pattern (write, consume, delete... in ONE partition) =====
-- All polls of a day in a single partition, each row expiring after 20 s
-- (= a consumer that deletes what it has processed). 57 000 rows per partition.
CREATE TABLE IF NOT EXISTS status_queue (
    day date, ts timestamp, station_id bigint,
    bikes int, mechanical int, ebikes int, docks int, is_renting boolean,
    PRIMARY KEY ((day), ts, station_id)
);
COPY status_queue (station_id, day, ts, bikes, mechanical, ebikes, docks, is_renting)
  FROM '/demo/data/station_status.csv' WITH HEADER = true AND BOOLSTYLE = '1,0' AND TTL = 20;
SELECT count(*) FROM status_queue WHERE day = '2026-11-16';

-- ===== Block D: wait 25 s, then ask for only 5 rows =====
SELECT * FROM status_queue WHERE day = '2026-11-16' LIMIT 5;
-- -> ReadFailure ... READ_TOO_MANY_TOMBSTONES: to find 5 live rows the replica scanned 100 001
--    tombstones (tombstone_failure_threshold) and aborted. Warning at 1 000 (tombstone_warn_threshold).

-- ===== Block E (teacher only, explain why it is dangerous) =====
-- Purge now: allow tombstones to be dropped at once, then force a compaction on every node:
ALTER TABLE status_queue WITH gc_grace_seconds = 0;
-- shell: for n in 1 2 3; do docker exec cassdemo-n$n nodetool flush velib status_queue; \
--                          docker exec cassdemo-n$n nodetool compact velib status_queue; done
SELECT * FROM status_queue WHERE day = '2026-11-16' LIMIT 5;     -- (0 rows), no error any more
-- gc_grace_seconds (default 864000 = 10 days) exists because a replica that was down during the
-- delete must receive the tombstone (hints or repair) BEFORE it is purged; otherwise the old value
-- comes back ("zombie" data). Rule: run a repair more often than gc_grace_seconds.
-- Real fixes: time buckets in the partition key, TTL on whole partitions + UCS/TWCS (whole SSTables
-- expire), TRUNCATE/DROP for bulk deletes, and do not use Cassandra as a queue (use Kafka).
DROP TABLE status_queue;
