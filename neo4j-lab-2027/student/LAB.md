# Neo4j lab — the bike network as a graph

**Duration:** 3 h (with a 10-min break) · **Tools:** Neo4j 2026.10 Community (Docker), Cypher 25, Python · **Team:** pairs · **Not graded** (peer feedback in Part 8)

## The story
You already know this city bike-sharing network: you cleaned its station feed with Spark and streamed it with Kafka. The operator now asks questions that are **about connections**, not about rows:

- *A courier's e-bike battery is almost flat: it can only ride 400 m between two docks. Can it get from Gare du Nord to Montparnasse? Through how many stations?*
- *Which stations are hubs of the network, not just busy ones?*
- *Do riders' trips form neighbourhoods? Do these match the administrative areas?*
- *An AI assistant must answer "can I trust last night's empty-station figures, and whom do I ask?" Where does it find the answer?*

In SQL, each of these is a recursive query or a self-join of unknown depth. In a graph database, **relationships are stored, not computed**: following one is a pointer hop, whatever the size of the table.

**Data.** 1,526 stations (the real Paris Vélib' station list, see the data card in the teacher's README) and **50,000 simulated trips** on Mon 16 and Tue 17 Nov 2026 (a gravity model: busy stations, short rides, rush hours). The trips are not real: some results (e.g. the communities in Part 5) come from how they were simulated. Part 8 also offers a small synthetic **supply chain**.

## What you will be able to do
1. Turn a relational schema into a graph model and defend the choice between node, relationship and property.
2. Load CSV data into Neo4j with constraints first, in batches, and check what did *not* load.
3. Write Cypher pattern matching with aggregation, existential subqueries, variable-length and shortest paths, using the current (Cypher 25 / GQL, the ISO graph query language) syntax.
4. Run graph algorithms (connected components, Dijkstra, PageRank, communities) and explain what they say about the network.
5. Read an execution plan (`EXPLAIN` / `PROFILE`) and fix a slow query with the right index.
6. Explain how a knowledge graph gives an AI agent the context that vector search alone misses (GraphRAG: retrieval-augmented generation over a graph).

## Setup — do it BEFORE the session (15 min)
You need Docker Desktop (or Docker Engine + Compose) and Python 3.10+ (the `neo4j` 6 driver needs it; pip picks the `numpy`, `scipy` and `networkx` versions that fit your Python). About 2 GB of disk.

**Memory:** Neo4j needs about 1.5 GB of RAM. **Stop your other Docker stacks first** (`docker ps`; `docker compose down` in the folder of any other lab) and **give Docker at least 4 GB** (Docker Desktop → Settings → Resources → Memory). With less, the kernel kills the Neo4j container (exit code 137) and `check_env.py` says so.

Check your Python first: `python3 --version` must print **3.10 or newer**. **macOS:** the stock `/usr/bin/python3` is 3.9 and pip then fails with "No matching distribution found"; install a newer Python with Homebrew (`brew install python@3.12`, then use `python3.12`) or the installer from python.org, and create the venv with that interpreter (`python3.12 -m venv .venv`).

```bash
docker compose up -d                       # Neo4j 2026.10.2 Community + GDS + APOC (first start: ~1 min)
python3 -m venv .venv && source .venv/bin/activate     # or python3.12; Windows: py -3 -m venv .venv, then .venv\Scripts\activate
pip install -r student/requirements.txt
python tools/check_env.py                  # must end with "Ready for the lab."
```
- **Neo4j Browser:** http://localhost:7474, user `neo4j`, password `neo4j-lab-2027` (a classroom password, the server only listens on your laptop).
- **Run a whole file:** `python tools/run_cypher.py student/my_lab.cypher` (prints each result as a table, plans, errors). Write your answers in `student/my_lab.cypher`; explore in the Browser.
- **Start again from scratch:** `python tools/reset_db.py` (empties the database).
- **A query never ends?** Read Part 6.5. Then `docker compose restart neo4j` (your data stays).
- Ports already used? `NEO4J_HTTP_PORT=17474 NEO4J_BOLT_PORT=17687 docker compose up -d` and `export NEO4J_URI=neo4j://localhost:17687`.

---

> **Check yourself as you go (read-only).** Write your short answers (letters, numbers, names) in
> `student/my_answers.py`, then run `python student/check.py` (or `python student/check.py N` for Part N) from the
> lab folder, venv active. For each step: ✓ or ✗ with a hint, what is in your database (constraints, nodes,
> relationships, indexes, your 7.2 query), and `Part N: x / y done (z%)`. Explained answers: `student/ANSWERS.md`,
> to open **after** you tried.

## Part 0 — Warm-up quiz (5 min, no computer)
Answer alone on paper, then compare with your neighbour. We go through the answers together.
1. In PostgreSQL, how would you list all stations reachable from station X in at most 3 hops of "less than 400 m apart"?
2. An index makes reads faster. What does it cost?
3. Name the four NoSQL families. Which one treats relationships as first-class data?
4. ACID or BASE: what would you expect from a single-server graph database? Why?
5. In your Spark lab, the station list and the status polls were two tables joined on `station_id`. What does that join cost each time you run it?

📊 Progress: `python student/check.py 0`

## Part 1 — From tables to a graph (15 min, paper first)
The relational schema of the operator:

```text
stations(station_id PK, code, name, lat, lon, capacity, card_terminal)
trips(trip_id PK, start_station_id FK→stations, end_station_id FK→stations, started_at, ended_at, bike_type)
```

Draw (on paper, or on https://arrows.app) a graph model that answers the four questions of the story. Decide:

| Decision | Your answer | Why |
|---|---|---|
| 1.1 What becomes a **node** label? | | |
| 1.2 Is a trip a **node** `(:Trip)` or a **relationship** `-[:TRIP]->`? Give one advantage of each. | | |
| 1.3 Where do `started_at`, `bike_type` go? | | |
| 1.4 The first digits of `code` are the arrondissement (`2008` → Paris 2; `21010` → suburban sector 21; the operator does not document what suburban prefixes mean, so the lab uses neutral names "Suburb sector N"). A property, or a node `(:Area)`? | | |
| 1.5 "At most 400 m apart" is not in the data. Compute it at query time, or store it as a relationship `NEAR`? | | |
| 1.6 50,000 trips but only ~46,000 distinct (origin, destination) pairs: is an aggregated relationship `FLOW {trips}` a good idea? What is its relational cousin? | | |

**Checkpoint:** compare with the model loaded in Part 2 (`CALL db.schema.visualization()`). Where you chose differently, are you wrong, or is your model good for other questions?

📊 Progress: `python student/check.py 1`

## Part 2 — Load the data (20 min)
Constraints first (they also create the indexes the load needs), then nodes, then relationships. The CSV files are in `data/`, which the server sees as its import folder (`file:///stations.csv`).

| Step | What you do | Checkpoint |
|---|---|---|
| 2.1 | Run the constraints and the index (given in `my_lab.cypher`). `SHOW CONSTRAINTS`. | 2 constraints |
| 2.2 | Read the stations load (given, worked example): `MERGE` on the key, typed properties, a `point`. Run it. | **1,526** stations |
| 2.3 | Complete the blanks: one `(:Area)` per area, `(:Station)-[:IN_AREA]->(:Area)`. | **46** areas, of which **20** in Paris |
| 2.4 | Complete the blanks: one `TRIP` relationship per CSV row, `CALL { … } IN TRANSACTIONS OF 10000 ROWS`. | see 2.5 |
| 2.5 | Write it: count the `TRIP` relationships. The file has 50,000 rows. Find the missing rows **with a query on the CSV**. | **49,997** trips; **3** rows point to station `999999999` |
| 2.6 | Run the `NEAR` load (given). Why `a.station_id < b.station_id`? Why is the "cartesian product" notification acceptable here? | **3,070** pairs, average **291 m** |
| 2.7 | Write it: `FLOW {trips, avg_minutes}` from `TRIP`, origin ≠ destination. | **46,268** FLOW relationships, carrying **49,246** trips, max **17** |

<details><summary>Hints</summary>

- 2.4: a `MATCH` that finds nothing produces no rows, so `CREATE` silently does nothing. That is why 2.5 exists.
- 2.5: `LOAD CSV … AS row WITH row WHERE NOT EXISTS { MATCH (:Station {station_id: toInteger(row.end_station_id)}) } RETURN row.trip_id`.
- 2.7: `MATCH (a:Station)-[t:TRIP]->(b:Station) WHERE a <> b WITH a, b, count(t) AS n, avg(t.minutes) AS m CREATE (a)-[:FLOW {…}]->(b)`.
</details>

**Think about it:** a relational foreign key would have *rejected* the 3 bad trips. Neo4j skipped them without an error. Which behaviour do you prefer, and how do you get the other one?

📊 Progress: `python student/check.py 2`

## Part 3 — Pattern matching and aggregation (25 min)
Write one query per step. Use the Browser to look at small results as a graph (`RETURN` nodes and relationships, add `LIMIT 25`).

| Step | Question | Checkpoint |
|---|---|---|
| 3.1 | Area and capacity of *Mairie du 2ème*; the 5 biggest stations of Paris 2 | Paris 2, 28 docks; Cléry - Montmartre, 58 |
| 3.2 | Top 5 stations by departures, with arrivals and `net_out` = departures − arrivals. Then top 5 by imbalance `abs(net_out)`. | Concorde - Place de la Madeleine 415 / 481; Invalides **−103** |
| 3.3 | Trips per hour of the day (`t.started_at.hour`), with e-bike count and average minutes | peaks at hours 8–9 and **18–19** (≈ 6,000/h) |
| 3.4 | Top 5 origin → destination pairs (use `FLOW`) with the straight-line distance | Concorde → Invalides, **17** trips, 1,368 m |
| 3.5 | Trips from one area to **another** area (a 4-hop pattern) — and the % of trips that stay in their area | Suburb sector 21 → Paris 15: **575**; **18.2%** stay |
| 3.6 | How many stations are never a destination? Of which with capacity 0? | **7**, of which **6** |
| 3.7 | The neighbours of *Mairie du 2ème* within 400 m, nearest first, as **one list** | **8** neighbours, the nearest at 97 m |
| 3.8 | Data quality: round trips (start = end)? Trips faster than 25 km/h? | **751** round trips; **97** too fast (max 37.9 km/h) |

<details><summary>Hints</summary>

- 3.2: `COUNT { (s)-[:TRIP]->() }` counts a pattern without a `MATCH` (no row explosion).
- 3.5: `MATCH (a1:Area)<-[:IN_AREA]-(:Station)-[t:TRIP]->(:Station)-[:IN_AREA]->(a2:Area) WHERE a1 <> a2`.
- 3.6: `WHERE NOT EXISTS { ()-[:TRIP]->(s) }`.
- 3.7: `ORDER BY` *before* `collect()` keeps the order inside the list.
- 3.8: `MATCH (s)-[t:TRIP]->(s)` — the same variable twice is a self-loop.
- Ties: when you `ORDER BY … LIMIT`, add a second sort key, otherwise rows that tie at the limit can change from one run to the next.
</details>

**Think about it:** write 3.5 in SQL. How many joins? Which version would you rather maintain?

📊 Progress: `python student/check.py 3`

## Part 4 — Paths: the courier with a flat battery (20 min)
`NEAR` is the walking/riding network of "≤ 400 m" hops.

| Step | Question | Checkpoint |
|---|---|---|
| 4.1 | Stations reachable from *Mairie du 2ème* in 1 to 3 hops. Write it with the old syntax `-[:NEAR*1..3]-` and with the GQL quantifier `-[:NEAR]-{1,3}`. Then count *paths* by length 1 to 6. | **65** distinct; paths: 8, 88, 944, 9,668, … |
| 4.2 | Fewest hops from *Gare du Nord - Saint-Vincent de Paul* to *Gare Montparnasse - Arrivée*: `SHORTEST 1` and the classic `shortestPath()` | **16** hops |
| 4.3 | How many paths tie for "fewest hops"? (`ALL SHORTEST`). Min and max meters among them. | **3,330** paths; 5,005 to 5,843 m |
| 4.4 | Same trip to *Hôpital Mondor*. What happens? Why? | no path (straight line 11.8 km) |
| 4.5 | Fewest hops if the courier can only stop at stations **with a card terminal** (a quantified path pattern with a `WHERE` inside) | **18** hops |

```cypher
// 4.5 skeleton: the WHERE applies to every repetition of the parenthesised step
MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})
          ((x:Station)-[:NEAR]-(y:Station) WHERE ___)+
          (b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p) AS hops;
```

**Think about it:**
- 4.1 counts 65 stations, but there are only 64 *other* stations. Who is the 65th? (Cypher paths never reuse a **relationship**, but they may come back to a **node**.)
- The path counts grow ×10 per hop. What does that tell you about `-[:NEAR*]-` with no upper bound?
- 4.2 gives the fewest **hops**. Is it the shortest in **meters**? (Part 5.3 answers.)

> **Box — the same in PostgreSQL (10 min, if time, or at home).** `docker compose --profile sql up -d` starts PostgreSQL 19, then
> `docker compose exec -w /data postgres psql -U lab -d velib -f /sql/recursive_cte.sql`.
> Read `student/sql/recursive_cte.sql`: it builds `NEAR` as a table, answers 4.1 with a **recursive CTE** (common table expression, `WITH RECURSIVE … CYCLE`) and 4.2 with a breadth-first search by levels. Checkpoints: **3,070** pairs, **64** stations, **16** hops, no path to Mondor. Compare the length and readability of each version. SQL can do it; which tool would you choose if *every* question of the operator were like this?

📊 Progress: `python student/check.py 4`

## Part 5 — Graph algorithms with GDS (15 min)
The **Graph Data Science** library (Community Edition: free, GPLv3, all algorithms, limited to 4 CPU cores) runs algorithms on an in-memory **projection**: *project → run → drop*.

| Step | What you do | Checkpoint |
|---|---|---|
| 5.1 | Project `NEAR` as an undirected weighted graph `near` (given below) | 1,526 nodes, 6,140 relationships |
| 5.2 | `gds.wcc.stream('near')`: number of connected components, biggest, isolated stations. Who is in Hôpital Mondor's component? | **339** components; biggest **1,061**; **271** isolated; Mondor + 1 station |
| 5.3 | `gds.shortestPath.dijkstra.stream` from Gare du Nord to Montparnasse, weighted by `meters` | **5,005 m**, 16 hops |
| 5.4 | Project `FLOW` (directed, property `trips`) as `flow` | 46,268 relationships |
| 5.5 | `gds.pageRank.stream('flow', {relationshipWeightProperty: 'trips'})`: top 10 | Concorde, Invalides, Station Tour de France |
| 5.6 | Communities: project `FLOW` **undirected** and run `gds.leiden.write(…, {randomSeed: 42, concurrency: 1, writeProperty: 'community'})`. Do communities match areas? | ~11 communities, modularity **0.38**; the 5 big ones are groups of neighbouring arrondissements |

```cypher
// 5.1 (given) a Cypher projection: one row per (source, target); isolated stations are kept by the OPTIONAL MATCH
MATCH (a:Station)
OPTIONAL MATCH (a)-[n:NEAR]->(b:Station)
WITH gds.graph.project('near', a, b, {relationshipProperties: n {.meters}}, {undirectedRelationshipTypes: ['*']}) AS g
RETURN g.graphName, g.nodeCount, g.relationshipCount;
```
Drop the projections at the end: `CALL gds.graph.drop('near')`.

**No GDS?** (`check_env.py` says WARN) Run `python student/networkx_alt.py`: the same algorithms with NetworkX in Python, on a copy of the graph. Compare the PageRank ranking with GDS's.

**Think about it:** the communities look geographic. Is that a discovery about Paris, or about how the trips were **simulated** (short trips are more likely)? What would you need to make the claim with real data?

📊 Progress: `python student/check.py 5`

## Part 6 — Indexes, constraints and query plans (15 min)
| Step | What you do | Checkpoint |
|---|---|---|
| 6.1 | `SHOW INDEXES`. Which index did you create, which ones came with the constraints? | |
| 6.2 | Create a second station with `station_id: 6293`. Then try `REQUIRE s.capacity IS :: INTEGER` and `REQUIRE s.name IS NOT NULL`. | duplicate rejected; the two others: *Enterprise Edition only* |
| 6.3 | `PROFILE` a lookup by `station_id`, then by `code` (no index). Create an index on `code`, `PROFILE` again (prefix `CYPHER replan=force`: plans are cached). | `NodeUniqueIndexSeek` vs `NodeByLabelScan` **1,527** db hits → `NodeIndexSeek` |
| 6.4 | `name CONTAINS 'Montparnasse'`: `PROFILE`, then create a `TEXT INDEX` on `name` and compare (use the hint `USING TEXT INDEX s:Station(name)`). Create a `POINT INDEX` on `location` and find the stations less than 300 m from the Eiffel Tower (48.8584, 2.2945). | 1,527 → **7** db hits, 6 stations; 2 stations near the tower |
| 6.5 | **The trap.** Drop both indexes on `name` (`DROP INDEX station_name`, and the text index). Run `EXPLAIN` (**not** PROFILE, not the query itself!) on the 4.2 query `SHORTEST 1`. Recreate the indexes, `EXPLAIN` again. | `StatefulShortestPath(All, Trail)` → `ShortestPath` |
| 6.6 | `PROFILE` the 3.5 query. Which operator does most of the work? | |

**Why 6.5 matters.** Without an index on `name`, the planner estimates ~76 candidate stations on each side and picks an algorithm that enumerates paths from one side: on this graph it **never finishes**. With the index it knows there is one station on each side and runs a fast bidirectional search (3 ms). Same query, same data, a different plan. Measured on Neo4j 2026.10.2: even the server's transaction timeout only *marks* this query as terminated; it keeps running for minutes. Lesson: **`EXPLAIN` before you run a path query on a big graph**, and look up nodes by an indexed key.

> **Box — Cypher 25, Cypher 5 and GQL.** GQL (ISO/IEC 39075:2024) is the first ISO standard query language for property graphs, and Cypher is converging towards it. Neo4j now has two Cypher versions: **Cypher 5** (frozen) and **Cypher 25** (gets the new features); this server runs Cypher 25 by default (`SHOW DATABASES YIELD name, defaultLanguage`). Verified on this server:
>
> | GQL / Cypher 25 | Classic Cypher | Same result |
> |---|---|---|
> | `MATCH (s:Station) FILTER s.capacity >= 60 RETURN count(s)` | `… WHERE s.capacity >= 60 …` | 62 |
> | `MATCH (s:Station {name: 'Mairie du 2ème'}) LET half = s.capacity / 2 RETURN half` | `WITH s, s.capacity / 2 AS half` | 14 |
> | `-[:NEAR]-{1,3}` · `SHORTEST k` · `ALL SHORTEST` | `-[:NEAR*1..3]-` · `shortestPath()` · `allShortestPaths()` | 65 |
> | `INSERT (:X)` · `… RETURN n NEXT RETURN n + 1` · `… FINISH` | `CREATE (:X)` · `WITH` | |
> | `s.capacity IS :: INTEGER` | (no equivalent) | true |
>
> `CYPHER 5 MATCH (s:Station) FILTER …` is a syntax error. What the 2017 slides show and no longer works: `CREATE INDEX ON :Station(name)` (now `CREATE INDEX name FOR (s:Station) ON (s.name)`), `DELETE` of a node that still has relationships (use `DETACH DELETE`); `[:NEAR|:IN_AREA]` still runs but is deprecated (write `[:NEAR|IN_AREA]`).

*— 10-min break somewhere around here —*

📊 Progress: `python student/check.py 6`

## Part 7 — A knowledge graph for an AI agent: GraphRAG (20 min)
Companies now build a **context layer** for their AI agents: a graph of their datasets, owners, lineage, business terms and known issues. Here is a small one for *this course's own data platform* (the PySpark, Kafka and Streaming labs).

| Step | What you do | Checkpoint |
|---|---|---|
| 7.1 | `python tools/run_cypher.py data/context-layer.cypher`. In the Browser: `MATCH p = (:Dashboard)-[:USES\|DERIVED_FROM]->+(d:Dataset) RETURN p`. Which raw datasets does the dashboard depend on (datasets with nothing upstream)? Who owns them? | 29 nodes (8 datasets, 4 jobs, 3 issues…); **2** raw sources, both owned by the **Mobility data team** |
| 7.2 | `python student/graphrag.py`: it embeds every node's text, stores the vectors in a Neo4j **vector index**, and retrieves the 3 nodes closest to the question. The graph step is missing: complete **TODO 7.2** (`EXPAND_QUERY`): for each dataset found, its owner and contact, and the **open issues anywhere upstream** in its lineage. | the answer names **agg.empty_station_episodes**, the **Ops analytics team**, and **2 open issues** via `fmt.station_status -> raw.station_status` |
| 7.3 | Run it with `--vector-only`. What does the answer miss? Why can vector search not find it? | no outage, no truncated files |
| 7.4 | Ask *"Who owns the trip graph?"*. Then add a fact: an open issue on `raw.station_information` (skeleton below), and ask again. What did you **not** have to do (compare with fine-tuning a model)? | before: owner only; after: the answer warns about your issue, *via graph.trips -> raw.station_information* |

```cypher
// 7.4 skeleton: a new fact is one CREATE; the next question uses it (graphrag.py re-embeds every node at start)
MATCH (d:Dataset {name: 'raw.station_information'})
CREATE (d)-[:HAS_ISSUE]->(:Issue:Searchable {name: 'Station coordinates reset', status: 'open',
        text: 'Issue: since 24/11 the station information feed returns latitude 0 for 12 stations.'});
```

The LLM (large language model) step is a **stub** (a template that writes the answer from the facts): no API, no cost, the same output every time. If you have [Ollama](https://ollama.com) with a small model, `--ollama mistral` sends the same prompt to a real local LLM.

<details><summary>Hints for 7.2</summary>

- Start from `MATCH (hit:Searchable) WHERE elementId(hit) IN $ids`. A glossary term found by the search leads to datasets through `(hit)<-[:ABOUT]-(d)`.
- Upstream, zero or more steps: `(d)-[:USES|DERIVED_FROM]->*(up:Dataset)-[:HAS_ISSUE]->(i:Issue {status: 'open'})`; put it in an `OPTIONAL MATCH` and bind the path (`lineage = …`) to return the dataset names along it.
- `collect({issue: i.text, via: [x IN nodes(lineage) WHERE x:Dataset | x.name]})`.
</details>

**Think about it:** the embedding here is a toy (hashed words). With a real embedding model, which part of the pipeline would change, and which part would stay exactly the same?

📊 Progress: `python student/check.py 7`

## Part 8 — Creativity: your own graph (30 min: 20 build + 10 pitch)
In pairs, pick **one** track, model it, load it, and write **three queries that a SQL table would answer badly**. At least one must use a variable-length path, a shortest path or a GDS algorithm.

| Track | Data | Example of a question worth asking |
|---|---|---|
| A. Vélib' deeper | the graph you have | Which 10 stations, if closed, would disconnect the most stations from the main NEAR component? Where should the rebalancing truck go first at 8 a.m.? |
| B. Supply chain | `data/supply-chain/*.csv` (synthetic: 30 suppliers, 32 parts with nested assemblies, 5 bikes) | Which products stop if Supplier 16 fails? How many raw parts does one e-bike need, all levels included? |
| C. Your project's lineage | the context-layer model of Part 7 | Model *your* big-data project (sources, DAG tasks, Parquet, indexes, dashboards). Which dashboard breaks if a source API dies? |
| D. Your idea | anything you can type or download in 10 minutes (check its licence) | Courses and prerequisites, a friendship graph of a book, movies… (the classic Neo4j movies example lives in the `neo4j-graph-examples/movies` repository, which has **no licence file**: fine to explore in class, do not republish it in your project) |

**Pitch in pods.** Groups of 3 teams. Each team has **3 minutes** to show its model (one picture), one query and its result; the two other teams fill the rubric below (one line each, on paper). Then the next team.

| Criterion | 0 | 1 | 2 |
|---|---|---|---|
| The question is worth asking | trivial | useful | the operator would pay for it |
| The model fits the question | tables in disguise | ok | relationships carry the meaning |
| The query uses the graph | could be one SQL join | paths or patterns | path/algorithm that SQL would struggle with |
| Result explained, limits said | no | partly | yes, incl. what the data cannot tell |

## Using generative AI in this lab
Allowed, as a tool you control: ask it for syntax, error messages, or to explain a plan. Not allowed: pasting a step and running the answer without understanding it. Every query you show in Part 8 must be one you can explain line by line. The checkpoints are there for you to **verify** what an assistant gives you: many assistants still write Neo4j 3/4 syntax (`CREATE INDEX ON`, `shortestPath` only, `db.index.vector.queryNodes`) that is removed or deprecated in Cypher 25.

## Cheat sheet
```cypher
MATCH (s:Station {name: 'X'})-[:NEAR]-(n) RETURN n.name                  // pattern
MATCH (a)-[t:TRIP]->(b) WHERE t.minutes > 30 RETURN count(*)              // filter on a relationship
RETURN COUNT { (s)-[:TRIP]->() }  ·  WHERE EXISTS { (s)-[:NEAR]-() }        // subqueries
MATCH p = (a)-[:NEAR]-{1,3}(b)  ·  MATCH p = SHORTEST 1 (a)-[:NEAR]-+(b)   // paths (GQL)
MERGE (a:Area {code: 2}) ON CREATE SET a.name = 'Paris 2'                  // get or create
MATCH (n) DETACH DELETE n                                                  // delete with relationships
EXPLAIN / PROFILE <query>  ·  SHOW INDEXES  ·  SHOW CONSTRAINTS             // plans and schema
```
Documentation: https://neo4j.com/docs/cypher-manual/current/ · GDS: https://neo4j.com/docs/graph-data-science/current/

## If something goes wrong
| Symptom | Fix |
|---|---|
| `check_env.py`: cannot connect | `docker compose ps`; wait 30 s after `up -d`; `docker compose logs neo4j` |
| `LOAD CSV`: file not found | run `docker compose` from the lab folder (it mounts `./data`) |
| a query runs forever | Part 6.5; `docker compose restart neo4j` |
| Neo4j stops by itself, `docker compose ps` shows `Exited (137)`, `check_env.py` says `killed (exit 137, OOMKilled=true)` | Out of memory: stop your other Docker stacks (`docker ps`, then `docker compose down` in their folder), give Docker ≥ 4 GB (Docker Desktop → Settings → Resources → Memory), then `docker compose up -d` (check: `docker inspect --format '{{.State.OOMKilled}}' neo4j-lab-neo4j`) |
| `no space left on device` in the logs | Docker's disk is full: `docker system df`, remove what *you* do not need |
| you broke the data | `python tools/reset_db.py`, then reload Part 2 |
