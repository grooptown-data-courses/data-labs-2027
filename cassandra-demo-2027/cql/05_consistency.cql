-- Cassandra demo 2027 — step 5: tunable consistency with nodes killed live (CAP in practice)
-- Two terminals: T1 = shell on the laptop (docker / nodetool), T2 = cqlsh on node 1
--   T2: docker exec -it cassdemo-n1 cqlsh
-- Keyspace velib has RF = 3 on 3 nodes: every node holds a replica of every row.
-- QUORUM = floor(RF/2) + 1 = 2 replicas.   R + W > RF  =>  a read sees the last write.
USE velib;

-- ===== A. All nodes up =====
-- T1: docker exec cassdemo-n1 nodetool status velib          (3 x UN, Owns 100.0 % each)
-- T1: docker exec cassdemo-n1 nodetool getendpoints velib station_latest 476183970   (3 replicas)
CONSISTENCY;                                   -- cqlsh default: ONE
CONSISTENCY QUORUM;
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;

-- ===== B. Kill one node =====
-- T1: docker stop cassdemo-n3        then nodetool status velib -> DN for node 3 (a few seconds)
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;   -- QUORUM: OK (2 of 3)
CONSISTENCY ALL;
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;
-- -> Unavailable: Cannot achieve consistency level ALL  {'required_replicas': 3, 'alive_replicas': 2}
--    (fails fast: the coordinator knows from gossip that node 3 is down)

-- ===== C. Kill a second node: the CAP choice is made per request =====
-- T1: docker stop cassdemo-n2        (only node 1 is up)
CONSISTENCY QUORUM;
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;
-- -> NoHostAvailable / Unavailable: Cannot achieve consistency level QUORUM (required 2, alive 1)
--    = choosing C: refuse to answer rather than risk an inconsistent answer.
CONSISTENCY ONE;
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;   -- answers: choosing A
UPDATE station_latest SET bikes = 5, ts = '2026-11-17 23:00:00+0000' WHERE station_id = 476183970;
-- the write succeeds with 1 replica; node 1 keeps a HINT for nodes 2 and 3
-- T1: docker exec cassdemo-n1 nodetool listpendinghints     (hints are flushed to files every 10 s;
--     it may still say "This node does not have any pending hints": the proof is the log line of block D)

-- ===== D. Bring the nodes back: hinted handoff =====
-- T1: docker start cassdemo-n2 cassdemo-n3      (~30-60 s, wait for UN UN UN)
-- T1: docker logs cassdemo-n1 2>&1 | grep -i "hinted handoff"   -> "Finished hinted handoff of file ..."
CONSISTENCY ALL;
SELECT station_id, bikes, ts FROM station_latest WHERE station_id = 476183970;   -- 5 on all replicas

-- ===== E. (optional, 5 min) A stale read, and read repair =====
-- T1: docker exec cassdemo-n1 nodetool disablehandoff        (switch off the safety net)
-- T1: docker stop cassdemo-n3
CONSISTENCY QUORUM;
UPDATE station_latest SET bikes = 7, ts = '2026-11-17 23:05:00+0000' WHERE station_id = 476183970;
-- T1: docker start cassdemo-n3 ; wait for UN
-- T3: docker exec -it cassdemo-n3 cqlsh     (node 3 missed the write and got no hint)
--   CONSISTENCY ONE;
--   SELECT station_id, bikes, ts FROM velib.station_latest WHERE station_id = 476183970;
--   -> repeat 5-6 times: maybe once 5 (stale: node 3 answered alone), otherwise 7. The dynamic snitch
--      sends reads to the fastest replica, and a node that just restarted is slow, so the stale value
--      may never show (recorded run: 5 once in 6 reads). The QUORUM trace below is the reliable proof.
--   CONSISTENCY QUORUM; TRACING ON;
--   SELECT station_id, bikes, ts FROM velib.station_latest WHERE station_id = 476183970;
--   -> 7, and the trace shows "Digest mismatch" then "Sending read-repair-mutation to .../node 3"
--   TRACING OFF; CONSISTENCY ONE;  SELECT ... -> 7 every time now (node 3 was repaired by the read)
-- T1: docker exec cassdemo-n1 nodetool enablehandoff
-- T1: docker exec cassdemo-n1 nodetool repair velib      (anti-entropy: the routine, scheduled cure)

-- ===== F. Reset the demo row (step 4 and the student tasks expect the original value) =====
CONSISTENCY QUORUM;
UPDATE station_latest SET bikes = 0, ts = '2026-11-17 22:55:02+0000' WHERE station_id = 476183970;
CONSISTENCY ONE;
