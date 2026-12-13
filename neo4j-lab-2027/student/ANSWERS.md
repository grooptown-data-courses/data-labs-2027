# Neo4j lab: answers (open only after you tried)

One answer per question of `LAB.md` (quiz, decision table, "Think about it") and per "write it" step, with the ids of `student/my_answers.py` and `student/check.py`. Click a line to open it.
**Try first**: write your answer in `student/my_answers.py`, run `python student/check.py`, read the hint of each ✗; then compare here.
Numbers come from the reference run (Neo4j 2026.10.2 Community, GDS, the lab dataset). The trips are **simulated**: some results describe the simulation, not Paris.

## Part 0: warm-up quiz

<details><summary>P0.1: three hops in PostgreSQL</summary>
<!-- answer: written -->

**b)** A **recursive CTE**: `WITH RECURSIVE reach(station, depth) AS (SELECT … UNION SELECT … JOIN near … WHERE depth < 3)` with a depth counter and a cycle guard (`CYCLE station SET is_cycle USING path`). It is exactly the PostgreSQL box at the end of Part 4 (`student/sql/recursive_cte.sql`): possible, but longer and harder to read than `-[:NEAR]-{1,3}`.
</details>

<details><summary>P0.2: what an index costs</summary>
<!-- answer: written -->

**b)** Every `INSERT` / `UPDATE` / `DELETE` must also update the index (slower writes), it takes **disk and memory**, and the planner has more plans to compare. An index pays when the column is read much more often than written.
</details>

<details><summary>P0.3: relationships as first-class data</summary>
<!-- answer: written -->

**Graph.** The four families: key-value, document, column-family (wide-column), graph. Only the graph family stores a relationship as data with its own type and properties; the others store a key and let the application join.
</details>

<details><summary>P0.4: ACID or BASE</summary>
<!-- answer: written -->

**b) ACID.** One server, so no partition between replicas to arbitrate: Neo4j gives real transactions (atomic, isolated, durable on disk). In a Neo4j cluster writes still go through a leader with consensus. **BASE** (basically available, soft state, eventually consistent) is the choice of stores that are **partitioned and replicated** and favour availability (Cassandra, DynamoDB).
</details>

<details><summary>P0.5: the cost of a join</summary>
<!-- answer: written -->

**b)** A join is **computed at every run**: Spark (or PostgreSQL) hashes or sorts both tables and matches the keys again, however often you ask. A graph stores the link **once** when it is created: following it later is a pointer hop ("index-free adjacency"), whatever the size of the tables.
</details>

## Part 1: from tables to a graph

<details><summary>1.1 and 1.3: nodes and properties</summary>
<!-- answer: written -->

**1.1** `Station` is a node (key `station_id`); so is `Area` (see 1.4). **1.3** `started_at`, `ended_at`, `minutes`, `bike_type` are **properties of the `TRIP` relationship**: they describe one ride between two stations.
</details>

<details><summary>Q1.2: a trip as a relationship or as a node</summary>
<!-- answer: written -->

**c)** As a **relationship** `-[:TRIP]->` it is compact and direct to traverse (Parts 3–5 hop from station to station). As a **node** `(:Trip)` it can link to more things (a bike, a user, an incident, a payment) and be indexed by time like any node. Both are defensible; the lab uses relationships because its questions go from station to station. A good model is the one that fits the questions.
</details>

<details><summary>Q1.4: Area as a property or a node</summary>
<!-- answer: written -->

**b) A node.** Questions **traverse** areas (3.5: trips from one area to another, a 4-hop pattern) and compare them with the communities (5.6). As a property you would group by a string; as a node the area is a place in the graph you can start from, count around and later attach facts to (population, a manager).
</details>

<details><summary>Q1.5: compute "≤ 400 m" or store <code>NEAR</code></summary>
<!-- answer: written -->

**b) Store it.** Computing it at query time is a Cartesian product: 1,526 × 1,526 ≈ 2.3 million distances, **at every hop** of a path query. Stored once (2.6), a hop is a pointer. The cost: `NEAR` must be rebuilt when a station moves or opens; that happens rarely.
</details>

<details><summary>Q1.6: an aggregated <code>FLOW {trips}</code></summary>
<!-- answer: written -->

A good idea for Parts 3.4 and 5 (46,268 relationships instead of 49,997, with a weight). Its relational cousin is a **materialised view** (a stored, pre-computed `GROUP BY`): fast to read, but it must be **recomputed when the trips change**, and it holds no detail (no times, no bike type).
</details>

## Part 2: load the data

<details><summary>Steps 2.3 and 2.4: the blanks</summary>

```cypher
MATCH (s:Station)
WITH s, toInteger(left(s.code, size(s.code) - 3)) AS area
MERGE (a:Area {code: area})
  ON CREATE SET a.name = CASE WHEN area <= 20 THEN 'Paris ' + toString(area) ELSE 'Suburb sector ' + toString(area) END
MERGE (s)-[:IN_AREA]->(a);
```
→ 46 areas, 20 in Paris. In 2.4: `MATCH (b:Station {station_id: toInteger(row.end_station_id)})` and `ended_at: datetime(row.ended_at)`. `CALL (row) { … } IN TRANSACTIONS OF 10000 ROWS` commits every 10,000 rows, so the server never holds 50,000 writes in memory at once. The guard lines above the `LOAD CSV` (given) stop the whole statement with `REFUSED: …` before any write when there is no `:Station` (run 2.1 and 2.2 first) or when `TRIP` is already loaded (a second run would double every trip).
</details>

<details><summary>Step 2.5 and Q2.5: what did not load, and the foreign-key behaviour</summary>

```cypher
MATCH ()-[t:TRIP]->() RETURN count(t) AS trips_loaded;               // 49,997
LOAD CSV WITH HEADERS FROM 'file:///trips.csv' AS row
WITH row WHERE NOT EXISTS { MATCH (:Station {station_id: toInteger(row.end_station_id)}) }
           OR NOT EXISTS { MATCH (:Station {station_id: toInteger(row.start_station_id)}) }
RETURN row.trip_id, row.start_station_id, row.end_station_id;      // 3 rows, station 999999999
```
**c)** Neo4j has **no foreign keys**: a `MATCH` that finds nothing produces no row, so the `CREATE` silently does nothing. A relational foreign key would have **rejected** the 3 rows with an error. To get that behaviour: check the file **before** loading (the query above, and stop if it returns rows), or load the bad rows apart (for example as `(:RejectedTrip)` nodes) and report them. Silent loss is the worst option: count what you load, always.
</details>

<details><summary>Q2.6: <code>a.station_id &lt; b.station_id</code> and the Cartesian product</summary>
<!-- answer: written -->

**b)** `NEAR` is symmetric: without the condition each pair would be created **twice** (a→b and b→a) and each station would be paired with itself (distance 0). With `<` there is one relationship per pair, and queries read it in both directions with `-[:NEAR]-` (no arrow). The "Cartesian product" notification warns that every station is compared with every station (≈ 2.3 M distances): acceptable because it runs **once**, at load time, on 1,526 nodes. → 3,070 pairs, average 291 m.
</details>

<details><summary>Step 2.7: FLOW</summary>

```cypher
MATCH (a:Station)-[t:TRIP]->(b:Station) WHERE a <> b
WITH a, b, count(t) AS n, avg(t.minutes) AS avg_min
CREATE (a)-[:FLOW {trips: n, avg_minutes: round(avg_min, 1)}]->(b);
```
46,268 FLOW, carrying 49,246 trips (49,997 − 751 round trips), max 17. Run it once: a second run creates a second copy of every FLOW (`CREATE`, not `MERGE`).
</details>

## Part 3: pattern matching and aggregation

<details><summary>Steps 3.1 to 3.4</summary>

```cypher
MATCH (s:Station {name: 'Mairie du 2ème'})-[:IN_AREA]->(a:Area) RETURN s.capacity, a.name;          // 28, Paris 2
MATCH (s:Station)-[:IN_AREA]->(:Area {code: 2}) RETURN s.name, s.capacity ORDER BY s.capacity DESC, s.name LIMIT 5;
MATCH (s:Station)
RETURN s.name, COUNT { (s)-[:TRIP]->() } AS departures, COUNT { ()-[:TRIP]->(s) } AS arrivals,
       COUNT { (s)-[:TRIP]->() } - COUNT { ()-[:TRIP]->(s) } AS net_out ORDER BY departures DESC, s.name LIMIT 5;
MATCH ()-[t:TRIP]->() RETURN t.started_at.hour AS hour, count(*) AS trips,
       sum(CASE t.bike_type WHEN 'ebike' THEN 1 ELSE 0 END) AS ebike, round(avg(t.minutes), 1) AS avg_minutes ORDER BY hour;
MATCH (a:Station)-[f:FLOW]->(b:Station)
RETURN a.name, b.name, f.trips, round(point.distance(a.location, b.location)) AS meters ORDER BY f.trips DESC, a.name, b.name LIMIT 5;
```
`COUNT { … }` counts a pattern per station without multiplying rows (two `MATCH`es on departures and arrivals would give departures × arrivals rows). `net_out` < 0 (Invalides −103) = a station that fills up: the rebalancing truck must empty it.
</details>

<details><summary>Step 3.5 and Q3.5: from one area to another</summary>

```cypher
MATCH (a1:Area)<-[:IN_AREA]-(:Station)-[t:TRIP]->(:Station)-[:IN_AREA]->(a2:Area) WHERE a1 <> a2
RETURN a1.name, a2.name, count(t) AS trips ORDER BY trips DESC, a1.name, a2.name LIMIT 5;    // Suburb sector 21 → Paris 15: 575
MATCH (a1:Area)<-[:IN_AREA]-(:Station)-[t:TRIP]->(:Station)-[:IN_AREA]->(a2:Area)
RETURN round(100.0 * sum(CASE WHEN a1 = a2 THEN 1 ELSE 0 END) / count(t), 1);              // 18.2%
```
**Q3.5: 4 joins** in SQL: `trips` ⋈ `stations` (start) ⋈ `areas` ⋈ `stations` (end) ⋈ `areas`, with two aliases of each table. The Cypher pattern reads like the drawing of the question; adding a fifth hop is one more arrow, not one more join with its aliases.
</details>

<details><summary>Steps 3.6 to 3.8</summary>

```cypher
MATCH (s:Station) WHERE NOT EXISTS { ()-[:TRIP]->(s) }
RETURN count(s), sum(CASE WHEN s.capacity = 0 THEN 1 ELSE 0 END);                         // 7, of which 6
MATCH (s:Station {name: 'Mairie du 2ème'}) OPTIONAL MATCH (s)-[n:NEAR]-(o:Station)
WITH s, n, o ORDER BY n.meters, o.name
RETURN count(o), collect(o.name + ' (' + toString(toInteger(n.meters)) + ' m)');           // 8, nearest 97 m
MATCH (s:Station)-[t:TRIP]->(s) RETURN count(t);                                            // 751 round trips
MATCH (a:Station)-[t:TRIP]->(b:Station) WHERE a <> b
WITH t, point.distance(a.location, b.location) / 1000.0 / (t.minutes / 60.0) AS kmh WHERE kmh > 25
RETURN count(t), round(max(kmh), 1);                                                        // 97, 37.9 km/h
```
Capacity 0 = stations that exist in the list but have no dock (closed or planned): nobody can end a trip there. The speed check uses the **straight line**, so the real speed was even higher: those 97 trips are data errors (clock, wrong station), not athletes.
</details>

## Part 4: paths

<details><summary>Step 4.1, Q4.1 and Q4.1b: 1 to 3 hops</summary>

```cypher
MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR*1..3]-(b:Station)
RETURN count(DISTINCT b) AS reachable_1_to_3_hops;
MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR]-{1,3}(b:Station)
RETURN count(DISTINCT b) AS reachable_1_to_3_hops;
MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR]-{1,3}(b:Station)
RETURN count(*) AS paths_not_distinct, count(DISTINCT b) AS distinct_stations;
// 65 includes a itself: a path may not reuse a RELATIONSHIP (trail) but may come back to a NODE (a triangle a-x-y-a)
MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR]-{1,3}(b:Station)
RETURN count(DISTINCT b) AS with_start, count(DISTINCT CASE WHEN b <> a THEN b END) AS other_stations;
// how the reach grows with depth (why unbounded * is dangerous on a dense graph)
MATCH (a:Station {name: 'Mairie du 2ème'})
MATCH p = (a)-[:NEAR]-{1,6}(b:Station)
WITH length(p) AS hops, count(*) AS paths, count(DISTINCT b) AS stations
RETURN hops, paths, stations ORDER BY hops;
```

`MATCH (a:Station {name: 'Mairie du 2ème'})-[:NEAR*1..3]-(b:Station) RETURN count(DISTINCT b)` and the same with `-[:NEAR]-{1,3}` → **65**.
**Q4.1 b)** The 65th is **the start station itself**: Cypher paths are *trails*, they never use the same **relationship** twice but may come back to a **node** (a triangle a–x–y–a). `count(DISTINCT CASE WHEN b <> a THEN b END)` gives 64; the SQL version with `CYCLE` forbids repeated nodes and also gives 64.
**Q4.1b c)** Paths by length: 8, 88, 944, 9,668, 97,229, 968,050 (×10 per hop). An unbounded `-[:NEAR*]-` enumerates every trail of the component: it may **never finish**. Always put an upper bound, or ask for a **shortest** path.
</details>

<details><summary>Steps 4.2, 4.3 and Q4.2: fewest hops</summary>

```cypher
// Fewest HOPS, not fewest meters: many paths tie (4.3), so the stations and the meters of the returned path
// can change from one run to the next. Fewest meters = a weighted shortest path (Dijkstra, Part 5.3).
MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p) AS hops, size(nodes(p)) AS stations_on_path;
MATCH p = shortestPath((a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR*]-(b:Station {name: 'Gare Montparnasse - Arrivée'}))
WITH p, reduce(m = 0, r IN relationships(p) | m + r.meters) AS meters
RETURN length(p) AS hops, 5005 <= meters <= 5843 AS meters_within_the_range_of_4_3;

MATCH p = ALL SHORTEST (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN count(p) AS equally_short_paths, min(length(p)) AS hops,
       min(reduce(m = 0, r IN relationships(p) | m + r.meters)) AS best_meters,
       max(reduce(m = 0, r IN relationships(p) | m + r.meters)) AS worst_meters;
// SHORTEST 3 = 3 paths of minimal length; with 3 330 ties at 16 hops, WHICH three is not defined (varies run to run)
MATCH p = SHORTEST 3 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN count(p) AS paths, collect(length(p)) AS hops;
```

`MATCH p = SHORTEST 1 (a {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b {name: 'Gare Montparnasse - Arrivée'}) RETURN length(p)` → **16** hops (same with `shortestPath((a)-[:NEAR*]-(b))`). `ALL SHORTEST` → **3,330** paths tie at 16 hops, from 5,005 to 5,843 m.
**Q4.2 b)** "Fewest hops" is **not** "fewest meters": 3,330 paths have 16 hops and their lengths differ by 838 m; which one `SHORTEST 1` returns is not defined. The shortest in meters is a **weighted** shortest path: Dijkstra on `meters` (5.3) → 5,005 m, here also in 16 hops.
</details>

<details><summary>Step 4.4 and Q4.4: Hôpital Mondor</summary>

```cypher
MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Hôpital Mondor'})
RETURN length(p) AS hops;
MATCH (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'}), (b:Station {name: 'Hôpital Mondor'})
RETURN round(point.distance(a.location, b.location)) AS straight_line_meters,
       COUNT { (b)-[:NEAR]-() } AS neighbours_of_mondor;
```

**c)** No row: there is **no chain** of ≤ 400 m hops from Gare du Nord to Hôpital Mondor (11.8 km in a straight line). The `NEAR` graph is **not connected**: Mondor is in a component of 2 stations (Part 5.2). A shortest path returns nothing rather than an error: check for an empty result.
</details>

<details><summary>Step 4.5: only via card terminals</summary>

```cypher
MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})
          ((x:Station)-[:NEAR]-(y:Station) WHERE y.card_terminal OR y.name = 'Gare Montparnasse - Arrivée')+
          (b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p);                                                                           // 18 hops
```
The `WHERE` inside the parenthesised step applies to **every repetition**: each station where the courier stops must have a terminal (the destination is allowed even without one). A constraint on every hop makes the path longer (18 instead of 16).
</details>

<details><summary>PostgreSQL box</summary>

Given file `student/sql/recursive_cte.sql`, run it and compare:

```bash
docker compose --profile sql up -d postgres
docker compose exec -w /data postgres psql -U lab -d velib -f /sql/recursive_cte.sql
```

The SQL file gives the same numbers (3,070 pairs, 64 stations, 16 hops, no path to Mondor), with about three times more lines, an explicit depth counter, a cycle guard, and a breadth-first search written by hand level by level. SQL **can** do it; if every question of the operator is a path, a graph database is the better daily tool.
</details>

## Part 5: graph algorithms

<details><summary>Step 5.2 and Q5.2: connected components</summary>

```cypher
CALL gds.wcc.stream('near') YIELD nodeId, componentId
WITH componentId, count(*) AS size
RETURN count(*), max(size), sum(CASE WHEN size = 1 THEN 1 ELSE 0 END);                    // 339, 1,061, 271
```
Collect the names of Mondor's component (`WHERE 'Hôpital Mondor' IN members`): **Hôpital Mondor** and **Bleuets - Bordières**. 271 stations have no neighbour within 400 m (mostly in the suburbs, where stations are far apart).
</details>

<details><summary>Steps 5.3 to 5.5: Dijkstra and PageRank</summary>

```cypher
MATCH (a:Station)
OPTIONAL MATCH (a)-[n:NEAR]->(b:Station)
WITH gds.graph.project('near', a, b,
       {relationshipProperties: n {.meters}},
       {undirectedRelationshipTypes: ['*']}) AS g
RETURN g.graphName AS graph, g.nodeCount AS nodes, g.relationshipCount AS relationships;

MATCH (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})
MATCH (b:Station {name: 'Gare Montparnasse - Arrivée'})
CALL gds.shortestPath.dijkstra.stream('near', {sourceNode: a, targetNode: b, relationshipWeightProperty: 'meters'})
YIELD totalCost, nodeIds
RETURN totalCost AS meters, size(nodeIds) - 1 AS hops;

MATCH (a:Station)
OPTIONAL MATCH (a)-[f:FLOW]->(b:Station)
WITH gds.graph.project('flow', a, b, {relationshipProperties: f {.trips}}) AS g
RETURN g.graphName AS graph, g.nodeCount AS nodes, g.relationshipCount AS relationships;

CALL gds.pageRank.stream('flow', {relationshipWeightProperty: 'trips'})
YIELD nodeId, score
WITH gds.util.asNode(nodeId) AS s, score
RETURN s.name AS station, round(score, 2) AS pagerank, COUNT { ()-[:TRIP]->(s) } AS arrivals
ORDER BY pagerank DESC, station LIMIT 10;
```

Dijkstra on `meters`: **5,005 m**, 16 hops (the best of the 3,330 ties of 4.3). PageRank on `FLOW` weighted by `trips`: Concorde - Place de la Madeleine, Invalides, Station Tour de France on top. PageRank ranks a station high when trips come **from stations that themselves receive many trips**: a hub of the network, not only a busy station.
</details>

<details><summary>Step 5.6 and Q5.6: communities</summary>

```cypher
// ORDER BY: GDS numbers the nodes in the order it sees them, and Leiden's result depends on that order
MATCH (a:Station)
OPTIONAL MATCH (a)-[f:FLOW]->(b:Station)
WITH a, b, f ORDER BY a.station_id, b.station_id
WITH gds.graph.project('flow_u', a, b, {relationshipProperties: f {.trips}}, {undirectedRelationshipTypes: ['*']}) AS g
RETURN g.graphName AS graph, g.relationshipCount AS relationships;
CALL gds.leiden.write('flow_u', {relationshipWeightProperty: 'trips', writeProperty: 'community', randomSeed: 42, concurrency: 1})
YIELD communityCount, modularity, nodePropertiesWritten
RETURN communityCount, round(modularity, 3) AS modularity, nodePropertiesWritten;
MATCH (s:Station)-[:IN_AREA]->(a:Area)
WITH s.community AS community, a.name AS area, count(*) AS n
ORDER BY community, n DESC, area  // area breaks ties (e.g. two areas with 40 stations) so the list is reproducible
WITH community, collect(area + ' (' + toString(n) + ')')[0..3] AS top_areas, sum(n) AS stations
RETURN stations, top_areas ORDER BY stations DESC, top_areas[0] LIMIT 8;
```

`gds.leiden.write('flow_u', {relationshipWeightProperty: 'trips', writeProperty: 'community', randomSeed: 42, concurrency: 1})` → about 11 communities, modularity 0.38; the big ones are groups of **neighbouring arrondissements**.
**Q5.6 b)** Mostly an artefact of the **simulation**: the trips come from a gravity model in which short trips are more likely, so neighbouring stations exchange more trips and the communities **must** look geographic. To make a claim about Paris you need **real** trip records, and a comparison with a null model (communities found in random graphs with the same degrees and distances), plus a check that the result is stable across seeds.
</details>

## Part 6: indexes and plans

<details><summary>Step 6.1 and Q6.1: which index is yours</summary>

```cypher
SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties, owningConstraint ORDER BY name;
```

`SHOW INDEXES` → `area_code` and `station_id` (RANGE, **owned by the constraints** of 2.1: a unique constraint creates its index), two LOOKUP indexes (built in: find nodes by label, relationships by type) and **`station_name`**, the only one you created (`owningConstraint` = null).
</details>

<details><summary>Step 6.2: constraints in Community Edition</summary>

```cypher
CREATE (:Station {station_id: 6293, name: 'Duplicate of Mairie du 2ème'});
// Community Edition: unique constraints yes; existence / property-type / key constraints are Enterprise-only
CREATE CONSTRAINT station_capacity_int IF NOT EXISTS FOR (s:Station) REQUIRE s.capacity IS :: INTEGER;
CREATE CONSTRAINT station_name_exists IF NOT EXISTS FOR (s:Station) REQUIRE s.name IS NOT NULL;
```

The duplicate `station_id: 6293` is rejected (`ConstraintValidationFailed`: the unique constraint works). `REQUIRE s.capacity IS :: INTEGER` (property type) and `REQUIRE s.name IS NOT NULL` (existence) fail with "requires Neo4j **Enterprise Edition**": Community only has unique constraints. Check types and missing values in the load (2.5) instead.
</details>

<details><summary>Steps 6.3 and 6.4: PROFILE</summary>

```cypher
PROFILE MATCH (s:Station {station_id: 6293}) RETURN s.name;
PROFILE MATCH (s:Station) WHERE s.code = '2008' RETURN s.name;
CREATE INDEX station_code IF NOT EXISTS FOR (s:Station) ON (s.code);
CALL db.awaitIndexes(60);
// plans are cached per query text: force a new plan now that the index exists
CYPHER replan=force PROFILE MATCH (s:Station) WHERE s.code = '2008' RETURN s.name;

PROFILE MATCH (s:Station) WHERE s.name CONTAINS 'Montparnasse' RETURN count(*) AS n;
CREATE TEXT INDEX station_name_text IF NOT EXISTS FOR (s:Station) ON (s.name);
CREATE POINT INDEX station_location IF NOT EXISTS FOR (s:Station) ON (s.location);
CALL db.awaitIndexes(60);
// With a RANGE and a TEXT index on name, the planner chooses by cost estimate and may still scan the range index
// (seen on 2026.10.2). An index hint makes the choice explicit: compare the db hits with the PROFILE above.
CYPHER replan=force PROFILE MATCH (s:Station) USING TEXT INDEX s:Station(name)
WHERE s.name CONTAINS 'Montparnasse' RETURN count(*) AS n;
PROFILE MATCH (s:Station)
WHERE point.distance(s.location, point({latitude: 48.8584, longitude: 2.2945})) < 300
RETURN s.name AS near_eiffel_tower;
```

By `station_id`: `NodeUniqueIndexSeek`, 2 db hits. By `code` without an index: `NodeByLabelScan` (1,527 db hits) + `Filter` on every station. After `CREATE INDEX station_code …` and `CYPHER replan=force`: `NodeIndexSeek`, 2 db hits. `CONTAINS 'Montparnasse'`: a scan of the RANGE index (1,527 hits) → with the TEXT index and the hint `NodeIndexContainsScan`, **7** db hits, 6 stations. The POINT index answers "< 300 m from the Eiffel Tower" with `NodeIndexSeekByRange`: 2 stations.
</details>

<details><summary>Step 6.5 and Q6.5: the planner trap</summary>

```cypher
// Without an index on name, the planner estimates 76 candidate stations on each side and picks
// StatefulShortestPath(All, Trail): it enumerates trails and never ends on this graph (DO NOT RUN, only EXPLAIN).
// (the text index of 6.4 also answers equality, so both name indexes must go)
DROP INDEX station_name IF EXISTS;
DROP INDEX station_name_text IF EXISTS;
CYPHER replan=force EXPLAIN MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p) AS hops;
CREATE INDEX station_name IF NOT EXISTS FOR (s:Station) ON (s.name);
CREATE TEXT INDEX station_name_text IF NOT EXISTS FOR (s:Station) ON (s.name);
CALL db.awaitIndexes(60);
CYPHER replan=force EXPLAIN MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})-[:NEAR]-+(b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p) AS hops;
```

Without any index on `name`: `EXPLAIN` shows **`StatefulShortestPath(All, Trail)`**; with the indexes back: **`ShortestPath`**.
**b)** The planner chooses from **statistics**. Without an index it estimates about 76 candidate stations on each side and picks a plan that **enumerates** trails from one side: on this dense graph it never finishes. With the index it knows there is exactly one station on each side and picks the fast **bidirectional** breadth-first search (≈ 3 ms). Same query, same data, another plan: `EXPLAIN` a path query before you run it, and look nodes up by an indexed key.
</details>

<details><summary>Step 6.6 and Q6.6: where the work goes in 3.5</summary>

```cypher
PROFILE MATCH (a1:Area)<-[:IN_AREA]-(:Station)-[t:TRIP]->(:Station)-[:IN_AREA]->(a2:Area)
WHERE a1 <> a2
RETURN a1.name AS from_area, a2.name AS to_area, count(t) AS trips
ORDER BY trips DESC LIMIT 3;
```

Read the `PROFILE` of 3.5 from the bottom: it starts from the 46 arrival areas `a2`, expands to their 1,526 stations, follows the 49,997 trips **backwards** to their start stations, then goes up to the start areas `a1`. The operator with the most db hits is that last **`Expand(All)`** `(start station)-[:IN_AREA]->(a1)`: one per trip, about 200,000 db hits (the exact figure changes from one run or install to another), before the `Filter a1 <> a2` and the `EagerAggregation`. The cost grows with the number of trips, not with the number of areas: to speed it up, pre-aggregate (`FLOW` per pair of areas) rather than add an index.
</details>

## Part 7: GraphRAG

<details><summary>Step 7.1: the dashboard's raw sources</summary>

```bash
python tools/run_cypher.py data/context-layer.cypher
```

```cypher
MATCH p = (:Dashboard)-[:USES|DERIVED_FROM]->+(d:Dataset) RETURN p;

MATCH (:Dashboard)-[:USES|DERIVED_FROM]->+(d:Dataset)
WHERE NOT EXISTS { (d)-[:USES|DERIVED_FROM]->() }
OPTIONAL MATCH (d)-[:OWNED_BY]->(t:Team)
RETURN DISTINCT d.name AS raw_source, t.name AS owner ORDER BY raw_source;
```

`MATCH p = (:Dashboard)-[:USES|DERIVED_FROM]->+(d:Dataset) RETURN p`: the datasets with nothing upstream (`WHERE NOT EXISTS { (d)-[:USES|DERIVED_FROM]->() }`) are the **2 raw sources** `raw.station_status` and `raw.station_information`, both owned by the **Mobility data team**.
</details>

<details><summary>Step 7.2: <code>EXPAND_QUERY</code> (TODO 7.2)</summary>

```cypher
MATCH (hit:Searchable) WHERE elementId(hit) IN $ids
OPTIONAL MATCH (hit)<-[:ABOUT]-(nb)
WITH collect(DISTINCT hit) + collect(DISTINCT nb) AS nodes
UNWIND nodes AS d
WITH DISTINCT d WHERE d:Dataset OR d:Dashboard
OPTIONAL MATCH (d)-[:OWNED_BY]->(t:Team)
OPTIONAL MATCH lineage = (d)-[:USES|DERIVED_FROM]->*(up:Dataset)-[:HAS_ISSUE]->(i:Issue {status: 'open'})
WITH d, t, i, [x IN nodes(lineage) WHERE NOT x:Issue | x.name] AS path ORDER BY size(path), path
WITH d, t, i, head(collect(path)) AS via ORDER BY i.text
RETURN d.name AS dataset, d.freshness AS freshness, t.name AS owner, t.contact AS contact,
       collect(CASE WHEN i IS NOT NULL THEN {issue: i.text, via: via} END) AS open_issues
ORDER BY dataset
```
`->*` = **zero** or more hops: zero covers the issues of the dataset itself. The `OPTIONAL MATCH` keeps a dataset that has no issue. `head(collect(path))` keeps the shortest lineage when an issue is reachable by several paths. The answer names `agg.empty_station_episodes`, the Ops analytics team and **2 open issues** via `agg.empty_station_episodes -> fmt.station_status -> raw.station_status` (the feed outage of 17/11 and the truncated files).
</details>

<details><summary>Step 7.3 and Q7.3: vector search only</summary>

```bash
python student/graphrag.py --vector-only
```

**b)** With `--vector-only` the answer only describes the dataset and the team: **no outage, no truncated files**. Vector search returns the nodes whose **text looks like the question**; the two issues are stored in other nodes, two hops **upstream** (`raw.station_status`), and their text ("feed was down", "truncated JSON") shares no words with "empty station episodes … who do I ask". Only the graph walk along the lineage reaches them: that is the point of GraphRAG.
</details>

<details><summary>Step 7.4 and Q7.4: a new fact</summary>

```bash
python student/graphrag.py "Who owns the trip graph?"
```

```cypher
MATCH (d:Dataset {name: 'raw.station_information'})
CREATE (d)-[:HAS_ISSUE]->(:Issue:Searchable {name: 'Station coordinates reset', status: 'open',
        text: 'Issue: since 24/11 the station information feed returns latitude 0 for 12 stations.'});
```

```bash
python student/graphrag.py "Who owns the trip graph?"
```

Before: "Who owns the trip graph?" gives the owner only. After the `CREATE` of the skeleton: the answer warns about "Station coordinates reset" *via graph.trips -> raw.station_information*.
**b)** You did **not** retrain, fine-tune or re-deploy a model: one `CREATE` in the graph, and the next question uses it. The knowledge lives in the **graph** (updated in a second, auditable, with an owner), not in model weights. That is why companies build a context layer for their agents.
</details>

<details><summary>Q7.5: with a real embedding model</summary>
<!-- answer: written -->

**b)** Only `embed()` (and `DIM`, the vector size of the model) changes: call the embedding model instead of the hashing trick. The vector index, the `SEARCH` query, the graph expansion (`EXPAND_QUERY`), the prompt and the LLM step stay exactly the same. Real embeddings find more synonyms; they still cannot find facts that are only reachable through relationships.
</details>

## Part 8: your own graph

<details><summary>What a good pitch looks like</summary>
<!-- answer: written -->

No single answer: the other teams use the rubric. A strong pitch has a question the operator would pay for, a model where **relationships carry the meaning**, at least one variable-length path, shortest path or algorithm, and says what the data **cannot** tell. Track B (supply chain) reference results: Suppliers 16, 19 and 22 each block all 5 products; the e-bike bill of materials needs 31 copper wires and 26 ball bearings; 6 raw parts have a single supplier.
</details>
