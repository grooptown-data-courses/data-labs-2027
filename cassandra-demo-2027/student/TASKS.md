# Cassandra 5.0 — optional take-home tasks (≈ 1 h 30)

You saw the demo in class. These tasks let you redo it on your own laptop and go one step further.
They are **optional and not graded**. English only.

## 0. Setup (15 min, once)

Prerequisites: Docker Desktop (or Docker Engine) with **at least 6 GB of memory** given to Docker,
~2 GB of free disk for the image, Python 3 for the check script.

```bash
cd cassandra-demo-2027
python3 check_env.py               # Docker, memory, free port 9042
docker compose up -d               # 3 nodes, started one after the other: 2-3 minutes
python3 check_env.py --cluster     # waits for "UN" x 3
docker exec -it cassdemo-n1 cqlsh -f /demo/cql/01_schema.cql
docker exec -it cassdemo-n1 cqlsh -f /demo/cql/02_load.cql
docker exec -it cassdemo-n1 cqlsh  # interactive shell; quit with exit
```

If port 9042 is taken (only matters for tools outside Docker):

```bash
CQL_PORT=19042 docker compose up -d
```

At the end (deletes the containers **and** the data):

```bash
docker compose down -v
```

The data: 200 Paris Vélib' stations polled every 5 minutes for 2 days (2026-11-16 and 2026-11-17),
the same dataset as the PySpark and Kafka labs. Times are in UTC; `day` is the **Paris** date.
Some rows are deliberately dirty (e.g. `bikes = -1`): Cassandra stores them, it has no `CHECK` constraint.

## Task 1 — Read the model (15 min)

Table `velib.station_status_by_day` has `PRIMARY KEY ((station_id, day), ts)` with `ts DESC`.

1. Write **one** query that returns the history of station `476183970` for the evening
   **22:00 → 01:00 Paris time on the night of 16 to 17 November** (Paris = UTC+1).
   How many partitions does it read? How many rows do you expect? (Hint: which `day` is 23:30 UTC?)
2. With `nodetool getendpoints velib station_status_by_day <station_id>:<day>` (run with
   `docker exec cassdemo-n1 nodetool ...`), find which nodes hold each of these partitions. Why all 3?
3. Why is `day` part of the partition key instead of only `station_id`? What would happen after one year?

## Task 2 — Model a new application (25 min)

The lecture's exercise, done properly. A video site has videos, users and comments. Two screens:

- **Q1** the comments of a video, newest first;
- **Q2** the comments written by a user, newest first, **with the video title**.

1. Draw the Chebotko diagram (one table per query) and write the `CREATE TABLE` statements in a
   new keyspace `videos` (replicated 3 times in data centre `paris`).
   Choose the type of the time column so that two comments written in the same millisecond do not collide.
2. Insert 3 comments so that both tables stay consistent. Which CQL construct makes the 2 writes
   all-or-nothing? What does it **not** guarantee?
3. Run Q1 and Q2. Then `DROP KEYSPACE videos;`.

## Task 3 — "When was station S empty on day D?" (15 min)

1. Write the query for station `476183970` on `2026-11-17`. It is refused: why?
   Add `ALLOW FILTERING`. Why is it acceptable **here**, and not in step 5 of the demo?
2. Create a SAI (Storage-Attached Index) on `station_status_by_day (bikes)` and run the query without `ALLOW FILTERING`.
3. Now count **all** empty polls of all stations with the index. It works: what does the coordinator
   have to do behind the scenes? Drop the index when you are done.

## Task 4 — Consistency, predicted then measured (20 min)

Keyspace `velib` has RF (replication factor) = 3. Fill this table **before** testing (✔ answers, ✘ error):

| Nodes down | read `ONE` | read `QUORUM` | read `ALL` | write `QUORUM` |
|---|---|---|---|---|
| *example, another keyspace with RF = 1: the only node that holds the row is down* | *✘* | *✘* | *✘* | *✘* |
| 0 | | | | |
| 1 (`docker stop cassdemo-n3`) | | | | |
| 2 (`docker stop cassdemo-n2` too) | | | | |

Then check each cell in cqlsh (`CONSISTENCY QUORUM;` then a `SELECT` / `UPDATE` on `velib.station_latest`).
Restart the nodes and wait for `UN` in `nodetool status velib`:

```bash
docker start cassdemo-n2 cassdemo-n3
```

1. Write the rule that tells when a read is guaranteed to see the last write (R, W, RF).
2. With 2 nodes down, which letter of CAP does `QUORUM` choose? And `ONE`?
3. Run the vector query of demo step 8 (`/demo/cql/07_vector.cql`) after `CONSISTENCY QUORUM;`.
   Read the warnings carefully. What consistency did you actually get?

## Task 5 — TTL, time to live (10 min)

1. Show `TTL(bikes)` and `WRITETIME(bikes)` for the latest row of station `476183970` on `2026-11-17`.
2. The table has `default_time_to_live = 2592000`. On which date will this row disappear: 30 days
   after `ts`, or 30 days after something else? Why does it matter for a historical import?
3. In one sentence: what is a tombstone, and why does a table used as a queue end in
   `READ_TOO_MANY_TOMBSTONES` (demo step 7)?

## Going further (no solution given)

- Add a second data centre `lyon` to the compose file (`CASSANDRA_DC: lyon`), change the keyspace
  to `{'paris': 3, 'lyon': 1}`, run `nodetool repair velib` and compare `QUORUM` with `LOCAL_QUORUM`.
- Read the Cassandra 5.0 documentation on Unified Compaction (UCS) and explain the
  `scaling_parameters: 'T4'` shown by `DESCRIBE TABLE`.
