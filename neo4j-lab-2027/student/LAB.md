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

**How each step reads.** Every step below gives, in this order: the **Goal** (what the operator wants and why), the **New words** (defined before you use them), what to **Do**, and what **You should see** (the numbers that tell you it worked, before you run the checker).

## Setup — do it BEFORE the session (15 min)

**Goal.** Start a Neo4j server on your laptop and a Python environment that can talk to it, so that the session starts with queries, not with installs.

**New words.**
- **Neo4j:** a graph database; it stores **nodes** (things), **relationships** (typed, directed links between two nodes) and **properties** (key–value pairs on both).
- **Cypher:** Neo4j's query language; you draw the pattern you look for, e.g. `(a:Station)-[:NEAR]-(b:Station)`.
- **Neo4j Browser:** the web console of the server (http://localhost:7474): type a query, see the result as a table or as a picture of the graph.
- **GDS** (Graph Data Science) and **APOC:** two plug-ins shipped in the lab's image; GDS runs graph algorithms (Part 5), APOC adds utility procedures.

**Do.** You need Docker Desktop (or Docker Engine + Compose) and Python 3.10+ (the `neo4j` 6 driver needs it; pip picks the `numpy`, `scipy` and `networkx` versions that fit your Python). About 2 GB of disk.

**Memory:** Neo4j needs about 1.5 GB of RAM. **Stop your other Docker stacks first**: `python tools/check_env.py` lists the containers of other labs still running with their memory and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them; `--yes` stops them without asking and **give Docker at least 4 GB** (Docker Desktop → Settings → Resources → Memory). With less, the kernel kills the Neo4j container (exit code 137) and `check_env.py` says so.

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
- **A query never ends?** Read step 6.5. Then `docker compose restart neo4j` (your data stays).
- Ports already used? `NEO4J_HTTP_PORT=17474 NEO4J_BOLT_PORT=17687 docker compose up -d` and `export NEO4J_URI=neo4j://localhost:17687`.

**You should see.** `check_env.py` ends with `Ready for the lab.` (a `WARN` about GDS is fine: Part 5 has a fallback); the Browser opens and logs you in.

---

> **Check yourself as you go (read-only).** Write your short answers (letters, numbers, names) in
> `student/my_answers.py` (each question there ends with a `→` line giving the exact answer format and an example; the same `→` line sits under each question below), then run `python student/check.py` (or `python student/check.py N` for Part N) from the
> lab folder, venv active. For each step: ✓ or ✗ with a hint, what is in your database (constraints, nodes,
> relationships, indexes, your 7.2 query), and `Part N: x / y checks right · …` then, on a new line, `Part N: z% right · ✓ done` or `✗ not done yet: …` (z counts right answers only). Explained answers: `student/ANSWERS.md`,
> to open **after** you tried.

## Part 0 — Warm-up quiz (5 min, no computer)

**Goal.** Bring back what you already know about SQL joins, indexes and NoSQL families, because every part of this lab compares the graph with them.

**New words.**
- **Hop:** one step from a node to a neighbour along one relationship.
- **Recursive CTE:** a SQL query (`WITH RECURSIVE …`) that calls itself, used to follow links of unknown depth.

**Do.** Answer alone on paper, then compare with your neighbour. We go through the answers together. Then write your choices in `student/my_answers.py`, ids `P0.1`–`P0.5`.
1. In PostgreSQL, how would you list all stations reachable from station X in at most 3 hops of "less than 400 m apart"?
   → `P0.1` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
2. An index makes reads faster. What does it cost?
   → `P0.2` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
3. Name the four NoSQL families. Which one treats relationships as first-class data?
   → `P0.3` in `my_answers.py`: *one word in quotes, the name of the family (key-value, document, wide-column, ...), e.g. "document"*
4. ACID or BASE: what would you expect from a single-server graph database? Why?
   → `P0.4` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
5. In your Spark lab, the station list and the status polls were two tables joined on `station_id`. What does that join cost each time you run it?
   → `P0.5` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**You should see.** 📊 `python student/check.py 0` lists `P0.1`–`P0.5` with ✓ or ✗ and a hint.

## Part 1 — From tables to a graph (15 min, paper first)

### 1.1–1.6 Paper model — decide node, relationship or property

**Goal.** Turn the operator's two tables into a graph model that can answer the four questions of the story, and be able to defend each choice.

**New words.**
- **Label:** the type of a node, written after a colon: `(:Station)`, `(:Area)`; a node can have several labels.
- **Relationship type:** the name of a relationship, in capitals by convention: `-[:TRIP]->`, `-[:NEAR]-`; a relationship always has one direction when stored, a query may ignore it.
- **Property:** a value stored on a node or on a relationship, e.g. `capacity` on a station, `started_at` on a trip.

**Do.** The relational schema of the operator:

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

Write your choices for 1.2, 1.4, 1.5 and 1.6 in `student/my_answers.py` (ids `Q1.2`, `Q1.4`, `Q1.5`, `Q1.6`).

- `Q1.2` → *ONE letter in quotes, e.g. "a"*
- `Q1.4` → *ONE letter in quotes, e.g. "c"*
- `Q1.5` → *ONE letter in quotes, e.g. "c"*
- `Q1.6` → *two words in quotes, the name of a kind of SQL object, e.g. "foreign key"*

**Checkpoint:** compare with the model loaded in Part 2 (`CALL db.schema.visualization()`). Where you chose differently, are you wrong, or is your model good for other questions?

**You should see.** A drawing with at least two node labels and a reason in every "Why" cell; 📊 `python student/check.py 1` lists `Q1.2`–`Q1.6`.

## Part 2 — Load the data (20 min)
Constraints first (they also create the indexes the load needs), then nodes, then relationships. **Create first, then load:** the given loads of 2.4 and 2.6 start with a guard that refuses (`REFUSED: …`, nothing written) when the stations of 2.2 are not there yet or when the relationships are already loaded, and says what to run first. The CSV files are in `data/`, which the server sees as its import folder (`file:///stations.csv`). Every statement of this part is in `student/my_lab.cypher` under `// --- Part 2.N`: given ones are ready to run, the others have `___` blanks or are yours to write.

### 2.1 Worked example — constraints first

**Goal.** Make sure two stations can never share a `station_id`, before loading anything, so that every later `MATCH` on the key is fast and unambiguous.

**New words.**
- **Uniqueness constraint:** `CREATE CONSTRAINT … REQUIRE s.station_id IS UNIQUE` refuses a second node with the same value; it also creates an index on that property.
- **Index:** a lookup structure that finds nodes by a property value without scanning every node of the label.

**Do.** Run the constraints and the index (given in `my_lab.cypher`). Then `SHOW CONSTRAINTS`.

**You should see.** **2** constraints.

### 2.2 Worked example — load the stations

**Goal.** Create one `(:Station)` node per line of `stations.csv`, with typed properties and a map position, because every later question starts from a station.

**New words.**
- **`LOAD CSV WITH HEADERS`:** reads a CSV file row by row; every value arrives as a **string**, so you convert it (`toInteger`, `toFloat`, `toBoolean`).
- **`MERGE`:** "get or create": it matches the pattern, and creates it only if it does not exist (safe to run twice).
- **`point`:** a spatial value (`point({latitude: …, longitude: …})`); `point.distance(a, b)` gives meters.

**Do.** Read the stations load (given, worked example) line by line: `MERGE` on the key, typed properties, a `point`. Run it.

**You should see.** **1,526** stations.

### 2.3 Completion — areas and `IN_AREA`

**Goal.** Turn the area hidden in each station code into its own node, so that Part 3 can travel *between* areas and Part 5 can compare areas with communities.

**New words.**
- **`MERGE` on a node + `ON CREATE SET`:** set properties only the first time the node is created (here the area's name).

**Do.** Complete the blanks of `// --- Part 2.3`: one `(:Area)` per area, `(:Station)-[:IN_AREA]->(:Area)`.

**You should see.** **46** areas, of which **20** in Paris.

### 2.4 Completion — trips, in batches

**Goal.** Load the 50,000 trips as `TRIP` relationships between two stations, without one giant transaction that would eat the server's memory.

**New words.**
- **`CALL (row) { … } IN TRANSACTIONS OF 10000 ROWS`:** runs the inner block in a new transaction every 10,000 rows (a batch).
- **`datetime(…)`:** turns an ISO text such as `2026-11-16T08:12:00+01:00` into a date-time value; `t.started_at.hour` then works.

**Do.** Complete the blanks of `// --- Part 2.4`: one `TRIP` relationship per CSV row, `CALL { … } IN TRANSACTIONS OF 10000 ROWS`.

**You should see.** The statement ends without an error; the count is step 2.5.

<details><summary>Hint 2.4</summary>

- 2.4: a `MATCH` that finds nothing produces no rows, so `CREATE` silently does nothing. That is why 2.5 exists.
</details>

### 2.5 Write it — what did *not* load?

**Goal.** Check the load: count the `TRIP` relationships and find, in the CSV itself, the rows that were dropped and why.

**New words.**
- **`NOT EXISTS { … }`:** an existential subquery; true when the pattern inside has no match.

**Do.** Write it: count the `TRIP` relationships. The file has 50,000 rows. Find the missing rows **with a query on the CSV**. Answer `Q2.5` in `my_answers.py`.
→ `Q2.5` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*

**Think about it:** a relational foreign key would have *rejected* the 3 bad trips. Neo4j skipped them without an error. Which behaviour do you prefer, and how do you get the other one?

**You should see.** **49,997** trips; **3** rows point to station `999999999`.

<details><summary>Hint 2.5</summary>

- 2.5: `LOAD CSV … AS row WITH row WHERE NOT EXISTS { MATCH (:Station {station_id: toInteger(row.end_station_id)}) } RETURN row.trip_id`.
</details>

### 2.6 Worked example — `NEAR`: stations at most 400 m apart

**Goal.** Store the "≤ 400 m" network the courier can ride, once, so that Part 4 can follow it hop by hop.

**New words.**
- **Cartesian product:** `MATCH (a:Station), (b:Station)` pairs every station with every station (1,526 × 1,526 rows); Neo4j shows a notification when a query does this.

**Do.** Run the `NEAR` load (given). Why `a.station_id < b.station_id`? Why is the "cartesian product" notification acceptable here? Answer `Q2.6`.
→ `Q2.6` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**You should see.** **3,070** pairs, average **291 m**.

### 2.7 Write it — `FLOW`: trips aggregated per pair

**Goal.** Summarise the trips into one `FLOW` relationship per (origin, destination) pair, because Parts 3 and 5 ask about flows between stations, not about single rides.

**New words.**
- **Implicit grouping:** in Cypher, `WITH a, b, count(t) AS n` groups by the non-aggregated keys (`a`, `b`); there is no `GROUP BY`.

**Do.** Write it: `FLOW {trips, avg_minutes}` from `TRIP`, origin ≠ destination.

**You should see.** **46,268** FLOW relationships, carrying **49,246** trips, max **17**.

<details><summary>Hint 2.7</summary>

- 2.7: `MATCH (a:Station)-[t:TRIP]->(b:Station) WHERE a <> b WITH a, b, count(t) AS n, avg(t.minutes) AS m CREATE (a)-[:FLOW {…}]->(b)`.
</details>

📊 Progress: `python student/check.py 2`

## Part 3 — Pattern matching and aggregation (25 min)
Write one query per step in `my_lab.cypher` (under `// --- Part 3`). Use the Browser to look at small results as a graph (`RETURN` nodes and relationships, add `LIMIT 25`). Ties: when you `ORDER BY … LIMIT`, add a second sort key, otherwise rows that tie at the limit can change from one run to the next.

### 3.1 A station and its area

**Goal.** Answer the operator's first question about one station: in which area is it, how big is it, and which stations of its area are bigger.

**New words.**
- **Pattern with a property map:** `(s:Station {name: 'Mairie du 2ème'})` matches the station with that exact name.

**Do.** Area and capacity of *Mairie du 2ème*; the 5 biggest stations of Paris 2.

**You should see.** Paris 2, 28 docks; Cléry - Montmartre, 58.

### 3.2 Departures, arrivals and imbalance

**Goal.** Find the busiest stations and the most unbalanced ones (more departures than arrivals, or the reverse), where the rebalancing trucks must go.

**New words.**
- **`COUNT { pattern }`:** counts the matches of a pattern for each row, without a `MATCH` that would multiply rows.

**Do.** Top 5 stations by departures, with arrivals and `net_out` = departures − arrivals. Then top 5 by imbalance `abs(net_out)`.

**You should see.** Concorde - Place de la Madeleine 415 / 481; Invalides **−103**.

<details><summary>Hint 3.2</summary>

- 3.2: `COUNT { (s)-[:TRIP]->() }` counts a pattern without a `MATCH` (no row explosion).
</details>

### 3.3 Trips per hour

**Goal.** Show when the network is used, hour by hour, with the share of e-bikes and the average ride time.

**New words.**
- **Temporal accessor:** `t.started_at.hour` reads the hour (0–23) of a date-time property.

**Do.** Trips per hour of the day (`t.started_at.hour`), with e-bike count and average minutes.

**You should see.** Peaks at hours 8–9 and **18–19** (≈ 6,000/h).

### 3.4 Top origin → destination pairs

**Goal.** Find the most travelled pairs of stations and how far apart they are.

**New words.** None: you reuse `FLOW` (step 2.7) and `point.distance` (step 2.2).

**Do.** Top 5 origin → destination pairs (use `FLOW`) with the straight-line distance.

**You should see.** Concorde → Invalides, **17** trips, 1,368 m.

### 3.5 From one area to another (4 hops)

**Goal.** Measure how many trips leave their area and between which areas, a question that needs four hops in one pattern.

**New words.**
- **Multi-hop pattern:** several relationships chained in one `MATCH`, read left to right like a sentence.

**Do.** Trips from one area to **another** area (a 4-hop pattern), and the % of trips that stay in their area. Answer `Q3.5` (joins in SQL).
→ `Q3.5` in `my_answers.py`: *the number of JOINs, a whole number, no quotes, e.g. 12*

**Think about it:** write 3.5 in SQL. How many joins? Which version would you rather maintain?

**You should see.** Suburb sector 21 → Paris 15: **575**; **18.2%** stay.

<details><summary>Hint 3.5</summary>

- 3.5: `MATCH (a1:Area)<-[:IN_AREA]-(:Station)-[t:TRIP]->(:Station)-[:IN_AREA]->(a2:Area) WHERE a1 <> a2`.
</details>

### 3.6 Stations nobody rides to

**Goal.** List the stations that are never a destination, to spot dead or closed docks.

**New words.**
- **`WHERE NOT EXISTS { pattern }`:** keeps the rows for which the pattern has no match (seen in step 2.5).

**Do.** How many stations are never a destination? Of which with capacity 0?

**You should see.** **7**, of which **6**.

<details><summary>Hint 3.6</summary>

- 3.6: `WHERE NOT EXISTS { ()-[:TRIP]->(s) }`.
</details>

### 3.7 Neighbours within 400 m, as one list

**Goal.** Give the app's "nearby stations" box for one station: its `NEAR` neighbours, nearest first, in a single value.

**New words.**
- **`collect()`:** an aggregation that gathers the values of a group into one list.

**Do.** The neighbours of *Mairie du 2ème* within 400 m, nearest first, as **one list**.

**You should see.** **8** neighbours, the nearest at 97 m.

<details><summary>Hint 3.7</summary>

- 3.7: `ORDER BY` *before* `collect()` keeps the order inside the list.
</details>

### 3.8 Data quality: round trips and impossible speeds

**Goal.** Find the suspicious trips before anyone builds a dashboard on them.

**New words.**
- **Self-loop:** a relationship whose start and end are the same node, matched with the same variable twice: `(s)-[t]->(s)`.

**Do.** Data quality: round trips (start = end)? Trips faster than 25 km/h?

**You should see.** **751** round trips; **97** too fast (max 37.9 km/h).

<details><summary>Hint 3.8</summary>

- 3.8: `MATCH (s)-[t:TRIP]->(s)` — the same variable twice is a self-loop.
</details>

📊 Progress: `python student/check.py 3`

## Part 4 — Paths: the courier with a flat battery (20 min)
`NEAR` is the walking/riding network of "≤ 400 m" hops. Write one query per step under `// --- Part 4` of `my_lab.cypher`.

### 4.1 Reachable in 1 to 3 hops

**Goal.** List where the courier can go from *Mairie du 2ème* in at most 3 short hops, and see how fast the number of paths grows with each hop.

**New words.**
- **Variable-length pattern:** `-[:NEAR*1..3]-` (classic Cypher) or the **GQL quantifier** `-[:NEAR]-{1,3}`: between 1 and 3 `NEAR` relationships in a row.
- **Path:** a sequence of nodes and relationships, bound to a variable with `p = …`; `length(p)` = its number of relationships.

**Do.** Stations reachable from *Mairie du 2ème* in 1 to 3 hops. Write it with the old syntax `-[:NEAR*1..3]-` and with the GQL quantifier `-[:NEAR]-{1,3}`. Then count *paths* by length 1 to 6. Answer `Q4.1` and `Q4.1b`.

- `Q4.1` → *ONE letter in quotes, e.g. "c"*
- `Q4.1b` → *ONE letter in quotes, e.g. "a"*

**Think about it:**
- 4.1 counts 65 stations, but there are only 64 *other* stations. Who is the 65th? (Cypher paths never reuse a **relationship**, but they may come back to a **node**.)
- The path counts grow ×10 per hop. What does that tell you about `-[:NEAR*]-` with no upper bound?

**You should see.** **65** distinct; paths: 8, 88, 944, 9,668, …

### 4.2 Fewest hops from Gare du Nord to Montparnasse

**Goal.** Answer the courier's question: can the flat-battery e-bike get from Gare du Nord to Montparnasse, and through how many stations?

**New words.**
- **`SHORTEST 1`:** the GQL way to ask for one path with the fewest relationships; the classic function is `shortestPath()`.

**Do.** Fewest hops from *Gare du Nord - Saint-Vincent de Paul* to *Gare Montparnasse - Arrivée*: `SHORTEST 1` and the classic `shortestPath()`. Answer `Q4.2`.
→ `Q4.2` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**Think about it:** 4.2 gives the fewest **hops**. Is it the shortest in **meters**? (Part 5.3 answers.)

**You should see.** **16** hops.

### 4.3 How many paths tie?

**Goal.** See that "the" shortest path is rarely unique, and how much the tied paths differ in meters.

**New words.**
- **`ALL SHORTEST`:** returns every path that has the minimum number of hops (classic: `allShortestPaths()`).

**Do.** How many paths tie for "fewest hops"? (`ALL SHORTEST`). Min and max meters among them.

**You should see.** **3,330** paths; 5,005 to 5,843 m.

### 4.4 Same trip to Hôpital Mondor

**Goal.** Try a destination far outside Paris and explain the result, before blaming the query.

**New words.** None: same query as 4.2, another destination.

**Do.** Same trip to *Hôpital Mondor*. What happens? Why? Answer `Q4.4`.
→ `Q4.4` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*

**You should see.** No path (straight line 11.8 km).

### 4.5 Completion — only through stations with a card terminal

**Goal.** Find the fewest hops when the courier may stop only at stations **with a card terminal**, a constraint on every intermediate station.

**New words.**
- **Quantified path pattern:** a parenthesised step repeated with `+` (one or more) or `{m,n}`; a `WHERE` inside the parentheses is checked on **every** repetition.

**Do.** Fill the `___` (a quantified path pattern with a `WHERE` inside):

```cypher
// 4.5 skeleton: the WHERE applies to every repetition of the parenthesised step
MATCH p = SHORTEST 1 (a:Station {name: 'Gare du Nord - Saint-Vincent de Paul'})
          ((x:Station)-[:NEAR]-(y:Station) WHERE ___)+
          (b:Station {name: 'Gare Montparnasse - Arrivée'})
RETURN length(p) AS hops;
```

**You should see.** **18** hops.

> **Box — the same in PostgreSQL (10 min, if time, or at home).** `docker compose --profile sql up -d` starts PostgreSQL 19, then
> `docker compose exec -w /data postgres psql -U lab -d velib -f /sql/recursive_cte.sql`.
> Read `student/sql/recursive_cte.sql`: it builds `NEAR` as a table, answers 4.1 with a **recursive CTE** (common table expression, `WITH RECURSIVE … CYCLE`) and 4.2 with a breadth-first search by levels. Checkpoints: **3,070** pairs, **64** stations, **16** hops, no path to Mondor. Compare the length and readability of each version. SQL can do it; which tool would you choose if *every* question of the operator were like this?

📊 Progress: `python student/check.py 4`

## Part 5 — Graph algorithms with GDS (15 min)
The **Graph Data Science** library (Community Edition: free, GPLv3, all algorithms, limited to 4 CPU cores) runs algorithms on an in-memory **projection**: *project → run → drop*.

**No GDS?** (`check_env.py` says WARN) Run `python student/networkx_alt.py`: the same algorithms with NetworkX in Python, on a copy of the graph. Compare the PageRank ranking with GDS's.

### 5.1 Worked example — project `NEAR`

**Goal.** Copy the `NEAR` network into memory, in the shape the algorithms need (undirected, weighted by meters).

**New words.**
- **Projection:** a named in-memory copy of part of the graph (`'near'`), on which GDS algorithms run; the database itself is not changed.
- **Undirected:** each `NEAR` relationship can be followed both ways (`undirectedRelationshipTypes: ['*']`), so the projection counts it twice.

**Do.** Project `NEAR` as an undirected weighted graph `near` (given below):

```cypher
// 5.1 (given) a Cypher projection: one row per (source, target); isolated stations are kept by the OPTIONAL MATCH
MATCH (a:Station)
OPTIONAL MATCH (a)-[n:NEAR]->(b:Station)
WITH gds.graph.project('near', a, b, {relationshipProperties: n {.meters}}, {undirectedRelationshipTypes: ['*']}) AS g
RETURN g.graphName, g.nodeCount, g.relationshipCount;
```
Drop the projections at the end: `CALL gds.graph.drop('near')`.

**You should see.** 1,526 nodes, 6,140 relationships.

### 5.2 Connected components

**Goal.** Find out which parts of the network are cut off from each other, which explains step 4.4.

**New words.**
- **Connected component:** a group of nodes where each can reach every other one; **WCC** (weakly connected components) finds them.
- **`.stream`:** a GDS mode that returns the result as rows (one per node) without writing to the database.

**Do.** `gds.wcc.stream('near')`: number of connected components, biggest, isolated stations. Who is in Hôpital Mondor's component? Answer `Q5.2`.
→ `Q5.2` in `my_answers.py`: *the station name in quotes, as in its `name` property (accents included), e.g. "Mairie du 12ème"*

**You should see.** **339** components; biggest **1,061**; **271** isolated; Mondor + 1 station.

### 5.3 Shortest path in meters (Dijkstra)

**Goal.** Answer the question left open in 4.2: the shortest route from Gare du Nord to Montparnasse in **meters**, not in hops.

**New words.**
- **Dijkstra:** the classic algorithm for the path of lowest total weight (here the sum of `meters`).

**Do.** `gds.shortestPath.dijkstra.stream` from Gare du Nord to Montparnasse, weighted by `meters`.

**You should see.** **5,005 m**, 16 hops.

### 5.4 Project `FLOW`

**Goal.** Copy the trip flows into memory, directed and weighted by the number of trips, for the ranking of step 5.5.

**New words.** None: a projection like 5.1, on `FLOW`, directed, with the property `trips`.

**Do.** Project `FLOW` (directed, property `trips`) as `flow`.

**You should see.** 46,268 relationships.

### 5.5 PageRank: the hubs

**Goal.** Find the stations that are hubs of the network (reached from other important stations), not only busy ones.

**New words.**
- **PageRank:** a score where a node is important if important nodes send it a lot (here, trips); weighted by `trips`.

**Do.** `gds.pageRank.stream('flow', {relationshipWeightProperty: 'trips'})`: top 10.

**You should see.** Concorde, Invalides, Station Tour de France.

### 5.6 ★ Communities

**Goal.** See whether riders' trips form neighbourhoods, and whether these match the administrative areas.

**New words.**
- **Community detection (Leiden):** groups nodes that have many relationships inside the group and few outside.
- **Modularity:** a score of how good that split is (0 = no structure; higher = clearer communities).
- **`.write`:** a GDS mode that writes the result back to the database as a node property (`community`).

**Do.** Communities: project `FLOW` **undirected** and run `gds.leiden.write(…, {randomSeed: 42, concurrency: 1, writeProperty: 'community'})`. Do communities match areas? Answer `Q5.6`.
→ `Q5.6` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**Think about it:** the communities look geographic. Is that a discovery about Paris, or about how the trips were **simulated** (short trips are more likely)? What would you need to make the claim with real data?

**You should see.** ~11 communities, modularity **0.38**; the 5 big ones are groups of neighbouring arrondissements.

📊 Progress: `python student/check.py 5`

## Part 6 — Indexes, constraints and query plans (15 min)

### 6.1 Which indexes exist?

**Goal.** Know which indexes the database has and where each comes from, before tuning anything.

**New words.**
- **`SHOW INDEXES`:** lists every index; its column `owningConstraint` names the constraint that created it (empty = an index you created yourself).

**Do.** `SHOW INDEXES`. Which index did you create, which ones came with the constraints? Answer `Q6.1`.
→ `Q6.1` in `my_answers.py`: *the index name in quotes, as SHOW INDEXES prints it in the `name` column, e.g. "my_index"*

**You should see.** Several indexes: those made by the two constraints of step 2.1 have an `owningConstraint`; the one created by a plain `CREATE INDEX` in 2.1 has none (the `LOOKUP` indexes are built in).

### 6.2 What a constraint refuses

**Goal.** Test what the constraints really protect, and what the Community edition cannot enforce.

**New words.**
- **Property type constraint** (`IS :: INTEGER`) and **existence constraint** (`IS NOT NULL`): two other kinds of constraints.

**Do.** Create a second station with `station_id: 6293`. Then try `REQUIRE s.capacity IS :: INTEGER` and `REQUIRE s.name IS NOT NULL`.

**You should see.** Duplicate rejected; the two others: *Enterprise Edition only*.

### 6.3 `PROFILE`: index seek vs label scan

**Goal.** See, in the plan, the difference between finding a station by an indexed key and by a property with no index, then fix it.

**New words.**
- **`PROFILE`:** runs the query and shows its plan with the real work done by each operator; **`EXPLAIN`** shows the plan **without** running it.
- **db hits:** the unit of work in a plan (one access to the store); fewer is better.
- **`NodeByLabelScan`** (reads every node of the label) vs **`NodeIndexSeek`** / **`NodeUniqueIndexSeek`** (goes straight to the matching nodes).

**Do.** `PROFILE` a lookup by `station_id`, then by `code` (no index). Create an index on `code`, `PROFILE` again (prefix `CYPHER replan=force`: plans are cached).

**You should see.** `NodeUniqueIndexSeek` vs `NodeByLabelScan` **1,527** db hits → `NodeIndexSeek`.

### 6.4 Text index and point index

**Goal.** Speed up a search by part of a name and a "near the Eiffel Tower" search, each with the index type made for it.

**New words.**
- **`TEXT INDEX`:** an index for string searches such as `CONTAINS`; the hint `USING TEXT INDEX` asks the planner to use it.
- **`POINT INDEX`:** an index on a `point` property for distance and bounding-box searches.

**Do.** `name CONTAINS 'Montparnasse'`: `PROFILE`, then create a `TEXT INDEX` on `name` and compare (use the hint `USING TEXT INDEX s:Station(name)`). Create a `POINT INDEX` on `location` and find the stations less than 300 m from the Eiffel Tower (48.8584, 2.2945).

**You should see.** 1,527 → **7** db hits, 6 stations; 2 stations near the tower.

### 6.5 The trap — a path query that never ends

**Goal.** See that the same path query gets a fast or a never-ending plan depending on one index, and learn to check with `EXPLAIN` first.

**New words.**
- **`StatefulShortestPath(All, Trail)`:** a plan operator that enumerates paths from one side; **`ShortestPath`:** the fast bidirectional search.

**Do.** Drop both indexes on `name` (`DROP INDEX station_name`, and the text index). Run `EXPLAIN` (**not** PROFILE, not the query itself!) on the 4.2 query `SHORTEST 1`. Recreate the indexes, `EXPLAIN` again. Answer `Q6.5`.
→ `Q6.5` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**You should see.** `StatefulShortestPath(All, Trail)` → `ShortestPath`.

**Why 6.5 matters.** Without an index on `name`, the planner estimates ~76 candidate stations on each side and picks an algorithm that enumerates paths from one side: on this graph it **never finishes**. With the index it knows there is one station on each side and runs a fast bidirectional search (3 ms). Same query, same data, a different plan. Measured on Neo4j 2026.10.2: even the server's transaction timeout only *marks* this query as terminated; it keeps running for minutes. Lesson: **`EXPLAIN` before you run a path query on a big graph**, and look up nodes by an indexed key.

### 6.6 Where does the 3.5 query spend its work?

**Goal.** Read a real plan and name the operator that does most of the work of the 4-hop query of step 3.5.

**New words.** None: you reuse `PROFILE` and db hits (step 6.3).

**Do.** `PROFILE` the 3.5 query. Which operator does most of the work? Answer `Q6.6`.
→ `Q6.6` in `my_answers.py`: *the operator name in quotes, as in the plan, e.g. "NodeIndexSeek"*

**You should see.** A plan tree with a db hits figure per operator; one operator stands out.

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

### 7.1 Worked example — load and walk the context layer

**Goal.** Load the context graph and follow the lineage of the dashboard by hand, to know what the AI assistant will have to find.

**New words.**
- **Lineage:** the chain "this dataset is derived from that one", here the relationships `USES` and `DERIVED_FROM`.
- **`->+`:** one or more hops in that direction (a quantified path, as in step 4.5).

**Do.** `python tools/run_cypher.py data/context-layer.cypher`. In the Browser: `MATCH p = (:Dashboard)-[:USES|DERIVED_FROM]->+(d:Dataset) RETURN p`. Which raw datasets does the dashboard depend on (datasets with nothing upstream)? Who owns them?

**You should see.** 29 nodes (8 datasets, 4 jobs, 3 issues…); **2** raw sources, both owned by the **Mobility data team**.

### 7.2 Completion — the graph step of GraphRAG (TODO 7.2)

**Goal.** Make the AI assistant answer "can I trust last night's empty-station figures, and whom do I ask?" by adding the graph walk that vector search alone cannot do.

**New words.**
- **Embedding:** a list of numbers (a vector) computed from a text, so that close texts get close vectors.
- **Vector index:** a Neo4j index that returns the nodes whose vectors are closest to the question's vector.
- **GraphRAG:** retrieval-augmented generation over a graph: find a few nodes by vector search, then **expand** them through relationships, and give all those facts to the language model.

**Do.** `python student/graphrag.py`: it embeds every node's text, stores the vectors in a Neo4j **vector index**, and retrieves the 3 nodes closest to the question. The graph step is missing: complete **TODO 7.2** (`EXPAND_QUERY`): for each dataset found, its owner and contact, and the **open issues anywhere upstream** in its lineage.

The LLM (large language model) step is a **stub** (a template that writes the answer from the facts): no API, no cost, the same output every time. If you have [Ollama](https://ollama.com) with a small model, `--ollama mistral` sends the same prompt to a real local LLM.

**You should see.** The answer names **agg.empty_station_episodes**, the **Ops analytics team**, and **2 open issues** via `fmt.station_status -> raw.station_status`.

<details><summary>Hints for 7.2</summary>

- Start from `MATCH (hit:Searchable) WHERE elementId(hit) IN $ids`. A glossary term found by the search leads to datasets through `(hit)<-[:ABOUT]-(d)`.
- Upstream, zero or more steps: `(d)-[:USES|DERIVED_FROM]->*(up:Dataset)-[:HAS_ISSUE]->(i:Issue {status: 'open'})`; put it in an `OPTIONAL MATCH` and bind the path (`lineage = …`) to return the dataset names along it.
- `collect({issue: i.text, via: [x IN nodes(lineage) WHERE x:Dataset | x.name]})`.
</details>

### 7.3 Vector search alone

**Goal.** See what the assistant misses without the graph step, and why.

**New words.** None: `--vector-only` skips your `EXPAND_QUERY`.

**Do.** Run it with `--vector-only`. What does the answer miss? Why can vector search not find it? Answer `Q7.3`.
→ `Q7.3` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

**You should see.** No outage, no truncated files.

### 7.4 Completion — add a fact, ask again

**Goal.** Teach the assistant a new fact by adding one node to the graph, and see the next answer use it.

**New words.** None: a `CREATE` attached to an existing node with `MATCH`.

**Do.** Ask *"Who owns the trip graph?"*. Then add a fact: an open issue on `raw.station_information` (skeleton below), and ask again. What did you **not** have to do (compare with fine-tuning a model)? Answer `Q7.4`.
→ `Q7.4` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

```cypher
// 7.4 skeleton: a new fact is one CREATE; the next question uses it (graphrag.py re-embeds every node at start)
MATCH (d:Dataset {name: 'raw.station_information'})
CREATE (d)-[:HAS_ISSUE]->(:Issue:Searchable {name: 'Station coordinates reset', status: 'open',
        text: 'Issue: since 24/11 the station information feed returns latitude 0 for 12 stations.'});
```

**You should see.** Before: owner only; after: the answer warns about your issue, *via graph.trips -> raw.station_information*.

**Think about it:** the embedding here is a toy (hashed words). With a real embedding model, which part of the pipeline would change, and which part would stay exactly the same? (`Q7.5`)
→ `Q7.5` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

📊 Progress: `python student/check.py 7`

## Part 8 — Creativity: your own graph (30 min: 20 build + 10 pitch)

**Goal.** Build a small graph of your own and show one question that a SQL table would answer badly.

**New words.**
- **Pod:** a group of 3 teams that pitch to each other and fill the rubric for each other.

**Do.** In pairs, pick **one** track, model it, load it, and write **three queries that a SQL table would answer badly**. At least one must use a variable-length path, a shortest path or a GDS algorithm. Write them under `// --- Part 8` of `my_lab.cypher`.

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

**You should see.** Three queries that run, one picture of your model, and two rubric lines from the other teams of your pod. Part 8 is not checked by `check.py`.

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
