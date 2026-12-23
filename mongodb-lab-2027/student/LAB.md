# Lab — MongoDB on real bike-sharing data (ISEP, session 9, 3 h)

**Story.** You join the data team of a bike-sharing operator. Every 5 minutes the public feed (GBFS, General Bikeshare Feed Specification, Paris Vélib' Métropole) publishes the state of every station: bikes available (mechanical / electric), free docks, whether the station is renting. You received two days of polls (Mon 16 and Tue 17 Nov 2026, 200 stations) and the station reference file. The product team wants a document database behind a mobile app ("nearest station with an e-bike"), and the analytics team wants answers ("when are stations empty?"). Your job today: load, query, aggregate, index, model, and decide whether MongoDB is the right tool.

The data is the **same dataset** as the PySpark lab and the Kafka lab: the station list and the starting state are real (fetched 2026-11-23), the two days are simulated, and **some mess was planted on purpose** (you will find it).

## Learning outcomes
By the end of the session you can:
1. **Query and modify** documents with `mongosh` and the current CRUD (create, read, update, delete) API, including arrays of sub-documents (`$elemMatch`).
2. **Write aggregation pipelines** (`$match`, `$group`, `$lookup`, `$unwind`, `$bucket`, `$setWindowFields`) that answer analytical questions and expose data-quality problems.
3. **Diagnose** a query with `explain("executionStats")` and **choose** an index: single field, compound (ESR rule), partial, unique, TTL, `2dsphere`.
4. **Justify** a document schema from the access patterns: embedding vs referencing, the bucket pattern, native time-series collections, schema validation.
5. **Explain** what multi-document transactions, write/read concern, replica-set failover and change streams guarantee, and **decide** between MongoDB and PostgreSQL `JSONB` for a given need.

**How the lab works.** Each part starts with a **worked example** (run it and read the output), then **completion** exercises (fill the `???`), then sometimes an **open task**. Every step is written as plain prose: what we want to know or build and why, each new word defined where it first appears, what to type or fill in, and the number or result you should see. If you do not get it, ask before moving on.

**🤔 Predict** = write your guess down *before* running. ★ = stretch, skip it if you are late.

**Check yourself as you go.** Write the answer of each 🤔 question in `student/my_answers.py` (ids `W1`, `Q1.1a` … `Q5.4`: a letter, a number or a name). Each question in `my_answers.py` ends with a **`→` line that says the exact answer format** (one letter in quotes, a whole number without quotes, a name or a time in quotes…) with an example that is never the answer; the same `→` line, with the id, sits under each 🤔 question below. Then run, from the lab folder:
```bash
python3 student/check.py        # all parts; `python3 student/check.py 3` = Part 3 only
```
It reads your database and your answers (it changes nothing) and prints ✓ / ✗ with a hint per step, `Part N: x / y checks right · …` then, on a new line, `Part N: z% right · ✓ done` or `✗ not done yet: …` (z counts right answers only) and an overall progress bar. The explained answers are in `student/ANSWERS.md`: open one **after** you tried.

**GenAI policy.** AI assistants are allowed for syntax. They are not allowed to replace your understanding: the teacher will ask you to explain one of your pipelines out loud, and the 🤔 questions come back in the final exam.

| Time | Part |
|---|---|
| 0:00–0:10 | Warm-up quiz (session 8) + environment check |
| 0:10–0:35 | Part 1 — First look and CRUD |
| 0:35–1:20 | Part 2 — Aggregation pipeline |
| 1:20–1:30 | Break |
| 1:30–2:05 | Part 3 — Indexes and `explain` |
| 2:05–2:35 | Part 4 — Schema design |
| 2:35–2:55 | Part 5 — Transactions, replica set, change streams |
| 2:55–3:00 | MongoDB or PostgreSQL? + exit ticket |

---

## 0. Set-up (do it at home, before the session)

At home, before the session, you start a MongoDB server on your laptop with the two days of Vélib' polls already loaded, so that the session starts with queries, not with installs. **Docker Compose** starts several containers described in one file (`docker-compose.yml`): here a MongoDB server and a one-shot *loader* container that imports the data. The server runs as a *replica set*, a group of MongoDB servers that hold the same data, one primary and some secondaries; ours has one node only, but transactions and change streams (Part 5) need a replica set. You talk to it with `mongosh`, the MongoDB shell, a JavaScript console connected to the database; it is inside the MongoDB image, so you install nothing else.

You need **Docker Desktop** (or Docker Engine on Linux) with Docker Compose v2, ~3 GB of free disk, and the lab folder with the dataset.

```bash
cd mongodb-lab-2027                      # the folder that contains docker-compose.yml
python3 -m zipfile -e velib-lab-data.zip data   # every OS (Windows: python) -> data/raw/stationfeed/...
python3 tools/check_env.py               # checks Docker, Compose, the dataset, port 27017
docker compose up -d                     # MongoDB 9.0.8 (one-node replica set) + loads the data (~20 s)
docker compose logs loader               # last line: "velib database ready."
python3 tools/check_env.py               # now also checks the database
```

Then open the shell:
```bash
docker compose exec mongo1 mongosh velib
```

You should see `velib database loaded: 198 stations, 114000 status documents` and `All good` from the second `check_env.py`, and a `mongosh` prompt that shows `velib`.

**Other Docker stacks still running?** `tools/check_env.py` lists the containers of other labs that are still up (they share Docker's memory with this lab, with the memory each one uses) and asks `Stop these N other containers to free memory for this lab? [y/N]`. Answer `y` to stop them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back later), or press Enter to keep them. This line stops them without asking:

```bash
python3 tools/check_env.py --yes
```

The data is **created first, then used**: write nothing into `velib` before the loader has said `velib database ready.` If the loader's log (first command) says `REFUSED: the velib database already holds data … but no finished load` (something was written before the load, or a load stopped halfway), run the second one: it drops `velib` and loads it again (your files in `my_answers/` are not touched).

```bash
docker compose logs loader
RELOAD=1 docker compose up loader
```

**Tip.** Write your answers in files, not only in the shell: create `my_answers/part1.js` in the lab folder (it is visible in the container as `/lab/my_answers/part1.js`) and run it with `load('/lab/my_answers/part1.js')`. Inside a file, use `printjson(...)` to show a result.

Port 27017 already used on your laptop? Start on another port:

```bash
MONGO_PORT=27018 docker compose up -d
```

Something broken? These two lines start again from scratch (you lose your changes, not the dataset):

```bash
docker compose down -v
docker compose up -d
```

### Warm-up quiz (5 min, no notes)

Three ideas of session 8 come back in this lab: CAP, denormalisation and quorums. Answer ids `W1`–`W3` in `student/my_answers.py`.
1. In the CAP theorem, during a network partition, what does a CP system give up? Where did session 8 put MongoDB, and with which setting can it change?
   → `W1` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
2. Session 8 turned PEOPLE + CAR tables into one JSON document. Name one benefit and one cost of that denormalisation.
   → `W2` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
3. With N = 3 replicas, W = 2, R = 1: can a read return a stale value? Why?
   → `W3` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

Run the checker: you should see it list `W1`–`W3` as answered (✓ or ✗ with a hint).

```bash
python3 student/check.py
```

---

## Part 1 — First look and CRUD (25 min)

### 1.1 Worked example — what did we load?

Before querying the database, know what is in it: which collections, how many documents, and what one document looks like. A *collection* is a set of documents, the MongoDB counterpart of a table, without a fixed list of columns. A *document* is one record, written as JSON and stored as **BSON** (binary JSON, with types such as `Long`, `ISODate`, `Boolean`). The second argument of `find`/`findOne` is the *projection*, which says which fields to return (`{ _id: 0 }` = hide `_id`).

Run these lines, then read one `status` document carefully:
```js
show collections
db.stations.countDocuments()
db.status.countDocuments()
db.load_log.find({ status: 'unreadable' })
db.status.findOne({}, { _id: 0 })                      // projection: hide _id
db.stations.findOne()
```
🤔 Answer in your file:
- (a) Which fields are typed `Long`, `ISODate`, `Boolean`? Why is `station_id` a `Long` and not a normal 32-bit integer? (Look at the largest value: `db.status.find().sort({station_id: -1}).limit(1)`.)
  → `Q1.1a` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*
- (b) `polled_at` of the first document is `2026-11-15T23:00:24Z` while the file is called `…20261116T000000.json`. Is that a bug?
  → `Q1.1b` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*
- (c) `bike_types` is an array of `{type, count}`. The source feed had `[{"mechanical": 18}, {"ebike": 9}]`: why did the loader reshape it (think about how you would *query* "stations with at least 5 e-bikes" in each shape)?
  → `Q1.1c` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*

You should see 198 stations, 114 000 status documents and 2 unreadable files.

### 1.2 Completion — filter, project, sort, limit

The first query of the app's station list shows the 5 biggest stations (capacity ≥ 50), only their name and capacity, biggest first, ties by name. The filter uses a *query operator*, a key starting with `$` inside a filter, such as `$gte` (greater than or equal): `{ capacity: { $gte: 50 } }` ≈ SQL `WHERE capacity >= 50`. Then `sort` / `limit` order and cut the result: `sort({ field: -1 })` = descending, `1` = ascending, and `limit(n)` keeps the first n.

Fill the `???`:
```js
db.stations.find({ capacity: { ??? } }, { ??? }).sort({ ??? }).limit(5)
db.stations.countDocuments({ ??? })
```

You should see that 17 stations have a capacity ≥ 50 and that the first result has capacity 60.

### 1.3 🤔 Predict — BSON (binary JSON) is typed

A query can return nothing when the value "looks" right, because MongoDB compares types as well as values. A `Long` is a 64-bit integer stored in BSON, while a plain JavaScript number typed in the shell is a *double*. And with *type bracketing*, a filter on a number only matches numbers and a filter on a string only matches strings: `21952` and `'21952'` are different values.

Station `21952` has `_id: Long('1055541632')` and `station_code: '21952'`. Predict 0 or 1 for each, write it down, then run:
```js
db.stations.countDocuments({ _id: 1055541632 })        // a JS number vs a stored Long
db.stations.countDocuments({ station_code: 21952 })
db.stations.countDocuments({ station_code: '21952' })
```
Explain the three results in one sentence each. (This is the most common "my query returns nothing" bug in real projects.)
→ `Q1.3` in `my_answers.py`: *your three results of 1.3 as 0 or 1, in order, separated by commas, in quotes, e.g. "0,0,1"*

You should see three counts of 0 or 1; compare them with your predictions before reading `ANSWERS.md`.

### 1.4 Completion — arrays of sub-documents

How many stations had at least 5 e-bikes at the Tuesday 08:00 poll? The obvious query over-counts, and you will see why. `bike_types` is an *array of sub-documents*, a field holding a list of small documents: `bike_types: [{type: 'mechanical', count: 18}, {type: 'ebike', count: 9}]`. With `$elemMatch`, all its conditions must hold on the **same** element of the array; with a *dotted path* such as `'bike_types.count'`, which reaches the field inside every element, each condition may match a **different** element.

Take the first poll at or after Tuesday 08:00 Paris time:
```js
const poll = db.status.findOne({ polled_at: { $gte: ISODate('2026-11-17T07:00:00Z') } }, { polled_at: 1 },
                               { sort: { polled_at: 1 } }).polled_at
```
Count the stations with **at least 5 e-bikes** at that poll, **twice**:
```js
// (a) with $elemMatch: both conditions on the SAME array element
db.status.countDocuments({ polled_at: poll, bike_types: { $elemMatch: { ??? } } })
// (b) with dotted paths
db.status.countDocuments({ polled_at: poll, 'bike_types.type': 'ebike', 'bike_types.count': { $gte: 5 } })
```
Then write the query that counts the stations with 0 bikes at that poll.

You should see 99 for (a). 🤔 (b) gives a **bigger** number: which documents does (b) match wrongly? Find one example. At that poll, 10 stations had 0 bikes.

- `Q1.4` → *the count returned by query (b), a whole number, no quotes, e.g. 1234*
- `Q1.4b` → *ONE letter in quotes, e.g. "a"*

### 1.5 Completion — create, update, delete

Users report problems at stations; we store them in a new `reports` collection and practise the current write API on it. Three *update operators* do most of the work: `$inc` adds to a number, `$push` appends to an array, `$set` writes a field. An *upsert* is an `updateOne(..., { upsert: true })` that inserts the document when the filter matches nothing, and `$setOnInsert` writes fields only in that case. After each write, read `modifiedCount` / `deletedCount`, the counts the shell prints, to know what really changed.

Create the collection:
```js
const st = db.stations.findOne({ name: 'Gare Montparnasse - Arrivée' })
const r = db.reports.insertOne({ station_id: st._id, kind: 'broken_dock', dock: 12,
                                 reported_at: new Date(), votes: 1, comments: [] })
db.reports.insertMany([ /* ??? one 'dirty_bike' report at the same station, one 'broken_dock' (dock 3) at station 1055541632 */ ])
```
Then, one statement each:
1. On report `r.insertedId`: add 1 vote (`$inc`), append the comment `{by: 'anon', text: 'still broken at 09:00'}` (`$push`) and set `status: 'confirmed'` (`$set`).
2. "Vote for dock 7 at Gare Montparnasse - Arrivée": if no report exists for that dock, create it with `votes: 1` (one `updateOne` with `upsert: true`; use `$setOnInsert` for the fields that only make sense at creation).
3. Set `priority: 'high'` on every `broken_dock` report.
4. Delete every `dirty_bike` report.

You should see `modifiedCount: 3` for statement 3 and `deletedCount: 1` for statement 4.

⚠ Old tutorials (and old slides) use `insert`, `update`, `remove`, `save`, `count`, `ensureIndex`: they were **removed** from the current shell API. Use `insertOne/insertMany`, `updateOne/updateMany/replaceOne`, `deleteOne/deleteMany`, `countDocuments`, `createIndex`.

### 1.6 Worked example — update with an aggregation pipeline

Part 3 needs a position for "nearest station" queries, so we give every station a *GeoJSON point* built from its `lon` / `lat`, inside the database: `{ type: 'Point', coordinates: [longitude, latitude] }`, the standard shape for a position. We do it with an *update with a pipeline*, an update whose second argument is a list `[ ... ]` of stages; inside it, `'$lon'` means "the value of the field `lon`", not the text `$lon`. Run:
```js
db.stations.updateMany({}, [ { $set: { location: { type: 'Point', coordinates: ['$lon', '$lat'] } } } ])
db.stations.findOne({}, { name: 1, location: 1 })
```

You should see `matchedCount: 198`, and a `location` field with two numbers. 🤔 Why longitude **first**?
→ `Q1.6` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

📊 **Progress:**

```bash
python3 student/check.py 1
```

---

## Part 2 — Aggregation pipeline (45 min)
A pipeline is a list of stages; each stage receives the documents of the previous one. Read it like a SQL query written in execution order: `$match` ≈ WHERE, `$group` ≈ GROUP BY, `$project`/`$set` ≈ SELECT, `$sort`, `$limit`, `$lookup` ≈ LEFT OUTER JOIN.

### 2.1 Worked example — when are stations empty?

The first question of the analytics team: at which hours of the day are renting stations most often empty? `$group` makes one output document per value of `_id`; its other fields are *accumulators* such as `$sum`. `$cond` is an if / then / else inside an expression, so `$sum` of a `$cond` counts the documents that meet a condition. Dates are stored in UTC, so the `timezone` option of `$hour` with `'Europe/Paris'` gives the local hour.

Run the pipeline and read each stage:
```js
db.status.aggregate([
  { $match: { is_renting: true } },
  { $group: {
      _id: { $hour: { date: '$polled_at', timezone: 'Europe/Paris' } },
      obs: { $sum: 1 },
      empty: { $sum: { $cond: [ { $eq: ['$num_bikes_available', 0] }, 1, 0 ] } } } },
  { $project: { _id: 0, hour: '$_id', obs: 1, empty: 1,
                pct_empty: { $round: [ { $multiply: [100, { $divide: ['$empty', '$obs'] }] }, 1 ] } } },
  { $sort: { pct_empty: -1, hour: 1 } },
  { $limit: 5 }
])
```

You should see hour 9 on the first line, 502 empty observations out of 4 740 (10.6%). 🤔 Remove the `timezone` option: what changes, and why is that a classic bug in dashboards?
→ `Q2.1` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 2.2 Completion — find the duplicates

The feed sometimes sends the same poll twice (a retry), and every later count is wrong until we know how many duplicates there are. A *duplicate key* is here a (station, poll time) pair seen more than once. `$addToSet` is an accumulator that collects the distinct values of a field into an array, and `$group` with `_id: null` makes one single output document for the whole input, like `SELECT count(*)` without `GROUP BY`.

Fill the `???` to count the pairs seen more than once and the number of **extra** documents they make:
```js
db.status.aggregate([
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, n: { ??? }, files: { $addToSet: '$source_file' } } },
  { $match: { ??? } },
  { $group: { _id: null, duplicate_keys: { $sum: 1 }, extra_docs: { ??? }, example_files: { $first: '$files' } } }
])
```

You should see 2 400 duplicate keys and 2 400 extra documents. Look at `example_files`: where do the duplicates come from?
→ `Q2.2` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 2.3 Completion — `$lookup` and `$unwind`: join the reference data

Joining the polls to the station reference file finds the planted *orphans*, polls whose `station_id` has no station in `stations`, and the impossible values (negative bikes, more bikes than docks). `$lookup` joins another collection; the matches land in an **array** field (`as: 'ref'`), empty when nothing matches. `$unwind` turns one document with an array of n elements into n documents, one per element.

(a) Which `station_id` values of `status` have **no** station in `stations`? Group first (200 ids), then join:
```js
db.status.aggregate([
  { $group: { _id: '$station_id', obs: { $sum: 1 } } },
  { $lookup: { from: 'stations', localField: '_id', foreignField: '_id', as: 'ref' } },
  { $match: { ??? } },                       // the join found nothing
])
```
(b) Join every status document to its station, `$unwind` the `ref` array, and count in **one** `$group`: the documents joined, the documents with `num_bikes_available < 0`, and those with more bikes than the station `capacity` (`$gt: ['$num_bikes_available', '$ref.capacity']`).

You should see (a) 2 orphan stations, 570 observations each. 🤔 Why group **before** the `$lookup` instead of joining 114 000 documents? (b) 112 860 joined, 20 negative, 14 over capacity. 🤔 Where did the orphans go during `$unwind`? Which option would keep them?

- `Q2.3a` → *ONE letter in quotes, e.g. "c"*
- `Q2.3b` → *the option name in quotes, spelt exactly as in the docs (camelCase, no $), e.g. "allowDiskUse"*

### 2.4 Completion — `$unwind` an array

The operator's home page shows the e-bikes and mechanical bikes available in the whole network; count them at the Tuesday 08:00 poll, with `$match`, `$unwind` (here on the `bike_types` array) and `$group` with `$sum`.

Write the pipeline: `$match` the poll `ISODate('2026-11-17T07:00:20Z')`, `$unwind` `bike_types`, `$group` by `bike_types.type` and `$sum` the counts.

You should see 1 124 e-bikes and 1 709 mechanical.

### 2.5 Completion — `$bucket`

To see how the network is sized, count the stations per capacity band, with their average capacity (`$avg`, the average accumulator). `$bucket` groups documents into ranges of a value: `boundaries: [0, 20, 30]` makes the bands [0, 20) and [20, 30), and `default` names the band of values outside every range.

Fill the `???`:
```js
db.stations.aggregate([
  { $bucket: { groupBy: ???, boundaries: [0, 20, 30, 40, 50, 100], default: 'other',
               output: { stations: { $sum: 1 }, avg_capacity: { ??? } } } }
])
```

You should see 24 / 71 / 55 / 31 / 17 stations. ★ Try `$bucketAuto` with `buckets: 4`: what does it optimise?
→ `Q2.5` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 2.6 Completion — window functions with `$setWindowFields`

The rebalancing trucks need the stations that most often **become empty**: a station becomes empty when it had bikes at the previous poll and 0 at this one. `$setWindowFields` computes a value per document from other documents of the same *window*, without merging them (like SQL `OVER (PARTITION BY … ORDER BY …)`); `partitionBy` / `sortBy` say which documents form one window (here one station) and in which order (here by poll time). Inside it, `$shift` reads a value from another document of the window, `by: -1` = the previous one (like `LAG()` in SQL, which you used in the relational labs).

Fill the `???` and finish the pipeline:
```js
db.status.aggregate([
  { $match: { is_renting: true } },
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, bikes: { $first: '$num_bikes_available' } } },  // why this?
  { $setWindowFields: {
      partitionBy: ???, sortBy: { ??? },
      output: { prev: { $shift: { output: '$bikes', by: -1 } } } } },
  { $match: { ??? } },
  { $group: { _id: '$_id.s', became_empty: { $sum: 1 } } },
  // ??? $lookup the station name, sort, keep 5
])
```

You should see at the top *Batignolles - Place de Clichy* with 26 events, then *Le Corbusier - Jean Jaurès* (25).
🤔 What is the first `$group` for? What would the duplicates do without it?
→ `Q2.6` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

★ A 1-hour moving average for station `Long('1055541632')`: `window: { range: [-1, 0], unit: 'hour' }` on `$avg`. ✅ At 07:55 Paris time on Tuesday: 9 bikes, moving average 14.3.

### 2.7 Open task — a "usable station" score (if you are fast; otherwise homework)

The operator wants a clean daily table it can trust: one document per station and day (Paris time) with the number of valid polls and the % of polls at which the station was *usable*, that is renting and returning, with ≥ 1 bike and ≥ 1 free dock. The pipeline ends with `$merge`, the last stage that writes its result into a collection, updating matching documents, so re-running the pipeline does not duplicate them.

Write the pipeline into a collection `station_daily`. Remove duplicates, orphans and impossible values first (2.2, 2.3), then compute, then `$merge`.

You should see 396 documents (198 stations × 2 days). Which stations are at 0% and why? Is a 0% station a data problem or a real one?
→ `Q2.7` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

📊 **Progress:**

```bash
python3 student/check.py 2
```

---

## Part 3 — Indexes and `explain` (35 min)
Read 4 numbers in every plan: the **stages** (`COLLSCAN` = full scan, `IXSCAN` = index, `FETCH` = read the document, `SORT` = in-memory sort), `nReturned`, `totalKeysExamined`, `totalDocsExamined`. The ideal: keys examined ≈ docs examined ≈ nReturned.

Copy this helper first (it prints the 4 numbers):
```js
function stats(cursor) {
  const e = cursor.explain('executionStats'), s = e.executionStats, st = [];
  (function walk(p) { if (!p) return; st.push(p.stage + (p.indexName ? `(${p.indexName})` : ''));
    walk(p.inputStage); (p.inputStages || []).forEach(walk); })(e.queryPlanner.winningPlan.queryPlan || e.queryPlanner.winningPlan);
  return { plan: st.join(' <- '), nReturned: s.nReturned, keys: s.totalKeysExamined, docs: s.totalDocsExamined };
}
```

### 3.1 Worked example — one station's day

The app's most common query reads one station's polls of one day, in time order; you will see, with numbers, what an index changes for it. `explain('executionStats')` runs the query and returns its *plan* (the stages) with the counts of keys and documents read. The index is a *compound index*, an index on several fields in a given order, here `{ station_id: 1, polled_at: 1 }`. Run:
```js
const SID = Long('1055541632')
const tuesday = { $gte: ISODate('2026-11-16T23:00:00Z'), $lt: ISODate('2026-11-17T23:00:00Z') }
stats(db.status.find({ station_id: SID, polled_at: tuesday }).sort({ polled_at: 1 }))
db.status.createIndex({ station_id: 1, polled_at: 1 })
stats(db.status.find({ station_id: SID, polled_at: tuesday }).sort({ polled_at: 1 }))
```

You should see `SORT <- COLLSCAN` before, 114 000 documents examined for 278 returned, and `FETCH <- IXSCAN` after, 278 / 278 / 278.

### 3.2 Completion — the order of a compound index (ESR rule)

Choose, by measuring, the best index for "every observation of an **empty** station, newest first": `db.status.find({ num_bikes_available: 0 }).sort({ polled_at: -1 })`. The measure will lead you to the *ESR rule*: in a compound index, put the fields tested by **E**quality first, then the **S**ort fields, then the **R**ange fields. To compare plans you use `hint`: `.hint('name')` forces the planner to use one named index.

Create three indexes with names (`{ name: 'bikes' }` etc.): `{num_bikes_available: 1}`, `{polled_at: 1}`, `{num_bikes_available: 1, polled_at: 1}`. Force each one with `.hint('name')` and fill the table:

| Index | Plan | keys | docs | In-memory SORT? |
|---|---|---|---|---|
| *example: the index of 3.1, with the query of 3.1* | *`FETCH <- IXSCAN`* | *278* | *278* | *no* |
| bikes | | | | |
| time | | | | |
| bikes_time | | | | |

You should see `bikes_time`: 6 367 / 6 367 and no `SORT` stage. `time` examines all 114 000. 🤔 State the **ESR rule** (Equality, Sort, Range) in your own words and say which index the planner picks without a hint. Drop the three indexes afterwards (`db.status.dropIndex('bikes')`…).

- `Q3.2` → *the index name in quotes, as explain() shows it in `indexName`, e.g. "station_id_1"*
- `Q3.2b` → *ONE letter in quotes, e.g. "c"*

### 3.3 Completion — a partial index

Index only the empty observations (~6% of the data), so that the "empty stations" queries are fast and the index stays small. A *partial index* only holds the documents matching a `partialFilterExpression`; a query can use it only if its filter guarantees the same condition. `indexSizes` gives the size in bytes of each index of a collection.

Fill the `???`, then run:
```js
db.status.createIndex({ polled_at: 1 }, { name: 'empty_only', partialFilterExpression: { ??? } })
stats(db.status.find({ num_bikes_available: 0, polled_at: tuesday }))
stats(db.status.find({ num_bikes_available: 1, polled_at: tuesday }))
db.status.stats().indexSizes
```

You should see the first query use `empty_only` (3 190 returned) and the second do a `COLLSCAN`. 🤔 Why can MongoDB not use the partial index for the second query? Compare the size of `empty_only` with `station_id_1_polled_at_1`.
→ `Q3.3` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 3.4 Completion — a unique index is a data contract

After removing the duplicates found in 2.2, make the database guarantee "one observation per station per poll" with a *unique index*, an index that refuses a second document with the same key; creating it fails if duplicates already exist, with *error code 11000*, MongoDB's "duplicate key" error. To keep one copy per key you will use `$slice`, which keeps part of an array: `{ $slice: ['$ids', 1, 100] }` = every element but the first.

🤔 Predict, then run and read the error:
```js
db.status.createIndex({ station_id: 1, polled_at: 1 }, { unique: true, name: 'one_obs_per_poll' })
```
Then delete the extra documents: group by (station, poll), keep one `_id`, collect the others, `deleteMany({ _id: { $in: [...] } })`. Hint: `$sort` on `source_file` first so that you keep the non-`_retry` copy. Drop the old non-unique `station_id_1_polled_at_1` (it is now redundant), create the unique index, then try to insert a duplicate.

You should see 2 400 deleted, 111 600 documents left; the duplicate insert fails with error code **11000**.
→ `Q3.4` in `my_answers.py`: *the numeric error code, digits only, no quotes, e.g. 50*

### 3.5 Worked example — a TTL index (data that expires)

Short-lived data, such as the "station empty" alerts of the app, can be deleted by the database itself with a *TTL index* (time to live): an index on a date field with `expireAfterSeconds`; a background task deletes the documents whose date is older than that. Run:
```js
db.alerts.createIndex({ created_at: 1 }, { expireAfterSeconds: 30 })
db.alerts.insertMany([ { kind: 'empty', created_at: new Date() }, { kind: 'full', created_at: new Date() },
                       { kind: 'kept', note: 'no created_at' } ])
db.alerts.countDocuments()          // 3 ... wait 2 minutes ... 1
```

You should see 3 documents, then 1 after about 2 minutes. 🤔 Why 2 minutes and not 30 seconds? Why is the third one never deleted? Give one real use of TTL in the Vélib' app.
→ `Q3.5` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 3.6 Completion — geospatial: "nearest station with an e-bike"

Now the mobile app's main question: from where I stand, which is the nearest station that has an e-bike? A `2dsphere` index is an index on GeoJSON points that computes distances on the Earth's sphere, in metres. With it, `$near` / `$maxDistance` is a filter that returns documents sorted by distance, up to a maximum in metres, and `$geoNear` is the pipeline stage version (it must be the first stage), where `distanceField` names the field that receives the distance.

Fill the `???` (1.5 km):
```js
db.stations.createIndex({ location: '2dsphere' })
const P = { type: 'Point', coordinates: [2.3210, 48.8412] }     // in front of Gare Montparnasse (approximate)
db.stations.find({ location: { $near: { $geometry: P, $maxDistance: ??? } } }, { _id: 0, name: 1 })   // 1.5 km
```
Then with `$geoNear` (first stage of a pipeline, `distanceField: 'dist_m'`): show the distances.
**Completion:** the nearest station that had **at least 3 e-bikes** at the Tuesday 08:00 poll: `$geoNear` then a `$lookup` with a `pipeline` on `status` (`$match` the poll and an `$elemMatch` on `bike_types`), keep the stations whose lookup is not empty, `$limit: 1`.

You should see 7 stations with `$near`; the nearest is *Gare Montparnasse - René Mouchotte*. `$geoNear`: 222 m and 315 m for the two nearest. Completion: *Gare Montparnasse - René Mouchotte*, 222 m, 4 e-bikes. 🤔 Why are distances in **metres** here, while old tutorials used `$center` in degrees?
→ `Q3.6` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

📊 **Progress:**

```bash
python3 student/check.py 3
```

---

## Part 4 — Schema design (30 min)
The question is never "what does the data look like?" but **"which queries must be fast, and how does the data grow?"**

### 4.1 Discussion — embed or reference? (5 min, pairs)

Decide with numbers whether the polls should be embedded in the station document or kept in their own collection. *Embedding* stores related data inside one document (Option A: one document per station with an array of all its polls); *referencing* stores it in another collection and links by id (Option B, what we have: stations and status in two collections). Keep in mind the *16 MB limit*, the maximum size of one BSON document.

Compute: polls per station in 2 days (`countDocuments`), average status document size (`db.status.stats().avgObjSize`), size of one station document **after one year** in option A.

You should see 558 polls, ~345 bytes, ≈ 35 MB per station per year: above the **16 MB** BSON document limit, and every new poll rewrites a growing document. 🤔 Give one case where embedding *is* the right choice in this domain (hint: the `reports` comments, the `bike_types` array).
→ `Q4.1` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 4.2 Completion — the bucket pattern

Hourly charts should read 24 documents instead of 288, so store the polls as one document per **station and hour**, with the 12 measures embedded and min / max / sum pre-computed. This is the *bucket pattern*: group many small measures into one document per entity and time slot. `$dateTrunc` rounds a date down to a unit (`'hour'`, `'day'`…), and `$out` is the last stage that replaces a whole collection with the pipeline's result.

Fill the `???`:
```js
db.status.aggregate([
  { $sort: { station_id: 1, polled_at: 1 } },
  { $group: {
      _id: { station_id: '$station_id', hour: { $dateTrunc: { date: '$polled_at', unit: ??? } } },
      n: { $sum: 1 }, min_bikes: { ??? }, max_bikes: { ??? }, sum_bikes: { $sum: '$num_bikes_available' },
      measures: { $push: { t: '$polled_at', bikes: '$num_bikes_available', docks: '$num_docks_available' } } } },
  { $out: 'status_hourly' }
])
```

You should see 9 600 bucket documents (200 stations × 48 hours).

### 4.3 Worked example — a native time-series collection

MongoDB can do the bucketing (and the compression) for you; compare it with your hand-made buckets. A *time-series collection* is declared with a `timeField` (the date) and a `metaField` (what identifies the series, here the station), plus a `granularity`, the expected interval between measures (`'minutes'` here); MongoDB stores the measures in compressed buckets. Run:
```js
db.createCollection('status_ts', { timeseries: { timeField: 'polled_at', metaField: 'meta', granularity: 'minutes' } })
db.status.aggregate([
  { $project: { _id: 0, polled_at: 1, meta: { station_id: '$station_id' },
                bikes: '$num_bikes_available', docks: '$num_docks_available' } },
  { $out: { db: 'velib', coll: 'status_ts',
            timeseries: { timeField: 'polled_at', metaField: 'meta', granularity: 'minutes' } } }
])
db.status_ts.countDocuments()
```
Then try a `$merge` into `status_ts` and read the error.

You should see 111 600 measurements, and that a `$merge` into a time-series collection is refused.

### 4.4 Completion — same question, three designs

Check that the three designs give the same answer, then compare what they cost on disk. `$collStats` / `storageStats` give the sizes of a collection: `size` = data before compression, `storageSize` = on disk, `totalIndexSize` = its indexes. Run `fsync` first: it forces MongoDB to write its memory to disk, so that the sizes are final.

Compute the average bikes per hour for station `Long('1055541632')` on Tuesday 07:00–10:00 Paris (`06:00Z`–`09:00Z`), on `status`, on `status_hourly` (no `$group` needed: `sum_bikes / n`) and on `status_ts`. Then compare the storage (run `db.adminCommand({ fsync: 1 })` first):
```js
['status', 'status_hourly', 'status_ts'].map(c => { const s = db.getCollection(c).aggregate([{ $collStats: { storageStats: {} } }]).next().storageStats;
  return { c, data_KB: Math.round(s.size / 1024), storage_KB: Math.round(s.storageSize / 1024), index_KB: Math.round(s.totalIndexSize / 1024) } })
```

You should see the three designs give the **same** three hourly averages: 14.3 (07:00), 1.3 (08:00) and 0 (09:00). Storage, orders of magnitude (exact values vary): `status` ≈ 7 500 KB, `status_hourly` ≈ 1 500 KB, `status_ts` < 100 KB on disk. 🤔 What do you lose with the bucket pattern and with the time-series collection? (Think about updating one measurement and about unique constraints.)
→ `Q4.4` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*

### 4.5 Completion — schema validation (the database enforces the contract)

"Schemaless" is a default, not an obligation: make the database refuse bad polls with a *validator*, a rule attached to a collection that every insert and update must pass. It is written in `$jsonSchema`, the validator language (`bsonType` per field, `minimum`, `required`), and a refused write fails with *error code 121*, "Document failed validation".

Create `status_checked` with a `$jsonSchema` validator: `station_id` is a `long`, `polled_at` a `date`, `num_bikes_available` and `num_docks_available` are `int` ≥ 0, all four required. Insert a good document, then one with `-1` bikes, one with `'3'` (string), one without `num_docks_available`.

You should see the good one inserted and the last three fail with code **121**.
→ `Q4.5` in `my_answers.py`: *the numeric error code, digits only, no quotes, e.g. 50*

★ Use the same `$jsonSchema` in a `$match` on `status`: how many documents would be rejected? ✅ 18.

📊 **Progress:**

```bash
python3 student/check.py 4
```

---

## Part 5 — Transactions, replica set, change streams (20 min)

**In one paragraph.** A write to **one document** is always atomic in MongoDB (that is why embedding often removes the need for transactions). Since 4.0, **multi-document transactions** give all-or-nothing across documents and collections, with snapshot isolation; they need a **replica set**, cost more and should stay short. The **write concern** says when a write is acknowledged: `w: 1` (the primary has it), `w: 'majority'` (default since 5.0: a majority of members has it, so it survives a failover), `j: true` (written to the on-disk journal). The **read concern** says what a read may see: `local` (default: the latest data on this node, possibly rolled back later), `majority` (only data acknowledged by a majority), `snapshot` (inside transactions). Session 8's quorum rule *R + W > N* is exactly this trade-off.

### 5.1 Completion — a transaction: renting a bike

Renting a bike is all or nothing: decrement `bikes`, increment `docks` **and** insert a trip, and a failed rental must leave no trace. The transaction is carried by a *session*, the client-side object you get from `startSession()`; `withTransaction` runs a function inside a transaction, commits if it returns, and aborts (undoes every write) if it throws.

Build `live` (the state of each station at the Tuesday 08:00 poll) and an empty `trips` collection:
```js
db.status.aggregate([ { $match: { polled_at: ISODate('2026-11-17T07:00:20Z') } },
  { $project: { _id: '$station_id', bikes: '$num_bikes_available', docks: '$num_docks_available' } }, { $out: 'live' } ])
db.createCollection('trips')
```
Fill the `???` of the update:
```js
function rent(stationId, user) {
  const session = db.getMongo().startSession()
  try {
    session.withTransaction(() => {
      const live = session.getDatabase('velib').live, trips = session.getDatabase('velib').trips
      const res = live.updateOne({ _id: stationId, bikes: { $gt: 0 } }, { ??? })
      trips.insertOne({ user, from: stationId, started_at: new Date() })
      if (res.modifiedCount === 0) throw new Error('no bike at ' + stationId)   // -> abort
    }, { readConcern: { level: 'snapshot' }, writeConcern: { w: 'majority' } })
    return 'committed'
  } catch (e) { return 'aborted: ' + e.message } finally { session.endSession() }
}
```
Rent at `Long('1055541632')` (6 bikes) and at an empty station (`db.live.findOne({ bikes: 0 })`).

You should see one commit, one abort, and **one** trip in `trips`. 🤔 The trip of the aborted rental was inserted *before* the error: where is it?
→ `Q5.1` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

### 5.2 Worked example — write concern

A write-concern error does not mean what it seems: the write may be there even though the command "failed". `w: 3` waits until 3 members of the replica set have the write, and `wtimeout` gives up waiting after that many milliseconds (the write itself is not undone). Run:
```js
db.runCommand({ insert: 'trips', documents: [{ user: 'carol' }], writeConcern: { w: 'majority', j: true } })
db.runCommand({ insert: 'trips', documents: [{ user: 'dave' }], writeConcern: { w: 3, wtimeout: 2000 } })
db.trips.countDocuments({ user: 'dave' })
```

You should see the second fail (`Not enough data-bearing nodes`: we have a one-node replica set) **but dave's trip is there**. 🤔 What does a write-concern error mean, then? What should the application do?
→ `Q5.2` in `my_answers.py`: *ONE letter in quotes, e.g. "a"*

### 5.3 Teacher demo (projector) — failover

On the projector, watch a replica set survive the loss of its primary: a *failover*, where the secondaries elect a new primary when the primary stops. `rs.stepDown()` asks the primary to step down, to trigger an election on purpose.

Watch: the command below starts two more members; `rs.add()` them, write with `w: 3`, read from a secondary (`readPref('secondary')`), then `rs.stepDown()`. Write down: how long was the cluster without a primary? What happens to writes sent during that time? *(Script: `solutions/part5_replica_set.js`; you can replay it at home.)*

```bash
docker compose --profile rs up -d
```

You should see a secondary elected primary within seconds, and the shell (connected with `?replicaSet=rs0`) follow it.

### 5.4 Completion — change streams: the database as an event log

Listen to the changes of a collection as they happen, and resume the stream after a stop: the way a MongoDB source connector feeds Kafka. A *change stream*, `collection.watch()`, returns a cursor of change events (insert, update, delete) read from the replica set's *oplog*, its log of every write; the oplog has a limited size, so old events eventually disappear. Each event's `_id` is a *resume token*: `resumeAfter: <token>` restarts the stream just after that event.

Open a **second terminal**, connect to the first member, and start a listener for 60 s:

```bash
docker compose exec mongo1 mongosh velib
```

```js
db.createCollection('events')
const cs = db.events.watch([ { $match: { operationType: { $in: ['insert', 'update'] } } } ], { fullDocument: 'updateLookup' })
for (let i = 0; i < 300; i++) { const e = cs.tryNext(); if (e) printjson({ op: e.operationType, doc: e.fullDocument, token: e._id }); else sleep(200) }
```
In the first terminal: insert `{ _id: 1, kind: 'empty' }`, insert `{ _id: 2, kind: 'full' }`, update `_id: 1` to `kind: 'refilled'`, delete `_id: 2`. Then copy the `token` of the first event and restart a listener with `db.events.watch([...], { resumeAfter: <token> })`.

You should see the listener print 3 events (the delete is filtered out). The resumed listener replays the 2 events that followed.
🤔 **Bridge to the Kafka session.** Map these words: resume token ↔ ?; oplog window ↔ ?; `watch()` filter ↔ ? (Kafka: *consumer offset*, *topic retention*, *consumer-side filtering / topic per event type*). What can Kafka do that a change stream cannot (several independent consumers replaying weeks of history, producers other than MongoDB…)? This is exactly how a MongoDB *source connector* feeds Kafka.
→ `Q5.4` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

📊 **Progress:**

```bash
python3 student/check.py 5
```

---

## Contrast box — the same question in PostgreSQL `JSONB` (teacher demo, or ★ at home)

To judge the two tools on the same work, answer the "became empty" question of 2.6 in SQL on the raw JSON files. They sit in a `JSONB` column, PostgreSQL's binary JSON column type, indexable and queryable with operators such as *containment* `@>` ("this JSON contains that JSON", served by a GIN index) and *JSONPath* `@?` ("this path expression finds a match").

The first command starts PostgreSQL 19 with the **raw poll files stored as they are** (one `jsonb` row per file, `tools/pg_load_velib.sql`); the second opens `psql` on it:

```bash
docker compose --profile pg up -d --wait
docker compose exec postgres psql -U postgres -d velib
```

Then run:
```sql
WITH dedup AS (
  SELECT DISTINCT ON (station_id, polled_at) station_id, polled_at, num_bikes_available AS bikes
  FROM status WHERE is_renting ORDER BY station_id, polled_at),          -- status = a view: jsonb_array_elements(doc->'data'->'stations')
w AS (SELECT station_id, bikes, lag(bikes) OVER (PARTITION BY station_id ORDER BY polled_at) AS prev FROM dedup)
SELECT s.name, count(*) AS became_empty FROM w JOIN stations s USING (station_id)
WHERE bikes = 0 AND prev > 0 GROUP BY s.name ORDER BY became_empty DESC, s.name LIMIT 5;
```
The first start loads the JSON files, about 30 s: `--wait` returns only when the data is ready. Without `--wait`, `relation "status" does not exist` just means "not loaded yet, wait and retry". `JSONB` also has containment (`doc @> '{"data": {"stations": [{"station_id": 1055541632, "num_bikes_available": 0}]}}'`, served by a GIN index) and JSONPath (`doc @? '$.data.stations[*] ? (@.num_bikes_available < 0)'`).

You should see the same 5 stations and the same counts (26, 25, 20, 19, 18).

| Choose **PostgreSQL (+ JSONB)** when… | Choose **MongoDB** when… |
|---|---|
| the core data is relational (joins, foreign keys, constraints) and only *some* attributes are flexible | the unit of work is one aggregate (a station with its reports, an order with its lines) read and written as a whole |
| you need complex multi-table transactions all the time | the schema evolves per document / per tenant, and validation can be added gradually |
| the team already runs PostgreSQL (one system to operate, back up, secure) | you need built-in horizontal scale-out (sharding) and replica-set failover with drivers that follow the primary |
| analytics in SQL, window functions, PostGIS for serious geo | change streams, time-series collections and geo queries out of the box for an app |

Both are legitimate; "NoSQL is faster" is not an argument. The honest question is the one of Part 4: **which access patterns, which growth, which consistency?**

## Exit ticket (2 min, on paper)
1. One query of today that was slow, and the index that fixed it (with the numbers).
2. Embedding or referencing for "a station and its last 3 user reports"? Why?
3. One situation in which you would pick PostgreSQL JSONB over MongoDB.

## Go further (homework, ★)
- Finish 2.7 and 4.5★. Then: `$facet` to compute three statistics in one pass; `$graphLookup` (what would it be useful for in a bike network?).
- Sharding: which **shard key** would you choose for `status` at the scale of the whole Vélib' network for 5 years (`station_id`? `polled_at`? hashed?) and why does `polled_at` alone create a hot shard? (Session 8, range vs hash partitioning.)
- Read the official SQL-to-MongoDB mapping chart in the MongoDB manual and the "Data modeling" chapter (patterns: bucket, extended reference, computed, outlier).
