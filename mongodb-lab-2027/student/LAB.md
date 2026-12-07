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

**How the lab works.** Each part starts with a **worked example** (run it and read the output), then **completion** exercises (fill the `???`), then sometimes an **open task**. After each step a **✅ checkpoint** gives the number you should get: if you do not get it, ask before moving on. **🤔 Predict** = write your guess down *before* running. ★ = stretch, skip it if you are late.

**Check yourself as you go.** Write the answer of each 🤔 question in `student/my_answers.py` (ids `W1`, `Q1.1a` … `Q5.4`: a letter, a number or a name), then run, from the lab folder:
```bash
python3 student/check.py        # all parts; `python3 student/check.py 3` = Part 3 only
```
It reads your database and your answers (it changes nothing) and prints ✓ / ✗ with a hint per step, `Part N: x / y done (z%)` and an overall progress bar. The explained answers are in `student/ANSWERS.md`: open one **after** you tried.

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
You need **Docker Desktop** (or Docker Engine on Linux) with Docker Compose v2, ~3 GB of free disk, and the lab folder with the dataset.

```bash
cd mongodb-lab-2027                      # the folder that contains docker-compose.yml
unzip velib-lab-data.zip -d data         # -> data/raw/stationfeed/...
python3 tools/check_env.py               # checks Docker, Compose, the dataset, port 27017
docker compose up -d                     # MongoDB 9.0.8 (one-node replica set) + loads the data (~20 s)
docker compose logs loader               # last line: "velib database ready."
python3 tools/check_env.py               # now also checks the database
```
✅ `velib database loaded: 198 stations, 114000 status documents` and `All good`.

Open the shell (the MongoDB image contains `mongosh`; you do not install anything else):
```bash
docker compose exec mongo1 mongosh velib
```
**Tip.** Write your answers in files, not only in the shell: create `my_answers/part1.js` in the lab folder (it is visible in the container as `/lab/my_answers/part1.js`) and run it with `load('/lab/my_answers/part1.js')`. Inside a file, use `printjson(...)` to show a result.

Port 27017 already used on your laptop? `MONGO_PORT=27018 docker compose up -d`. Something broken? `docker compose down -v && docker compose up -d` starts again from scratch (you lose your changes, not the dataset).

### Warm-up quiz (5 min, no notes)
Answer ids `W1`–`W3` in `student/my_answers.py`.
1. In the CAP theorem, during a network partition, what does a CP system give up? Where did session 8 put MongoDB, and with which setting can it change?
2. Session 8 turned PEOPLE + CAR tables into one JSON document. Name one benefit and one cost of that denormalisation.
3. With N = 3 replicas, W = 2, R = 1: can a read return a stale value? Why?

---

## Part 1 — First look and CRUD (25 min)

### 1.1 Worked example — what did we load?
```js
show collections
db.stations.countDocuments()
db.status.countDocuments()
db.load_log.find({ status: 'unreadable' })
db.status.findOne({}, { _id: 0 })                      // projection: hide _id
db.stations.findOne()
```
✅ 198 stations, 114 000 status documents, 2 unreadable files.

Read one `status` document carefully. 🤔 Answer in your file:
- (a) Which fields are typed `Long`, `ISODate`, `Boolean`? Why is `station_id` a `Long` and not a normal 32-bit integer? (Look at the largest value: `db.status.find().sort({station_id: -1}).limit(1)`.)
- (b) `polled_at` of the first document is `2026-11-15T23:00:24Z` while the file is called `…20261116T000000.json`. Is that a bug?
- (c) `bike_types` is an array of `{type, count}`. The source feed had `[{"mechanical": 18}, {"ebike": 9}]`: why did the loader reshape it (think about how you would *query* "stations with at least 5 e-bikes" in each shape)?

### 1.2 Completion — filter, project, sort, limit
The 5 biggest stations (capacity ≥ 50), only the name and capacity, biggest first, ties by name:
```js
db.stations.find({ capacity: { ??? } }, { ??? }).sort({ ??? }).limit(5)
db.stations.countDocuments({ ??? })
```
✅ 17 stations have a capacity ≥ 50; the first result has capacity 60.

### 1.3 🤔 Predict — BSON (binary JSON) is typed
Station `21952` has `_id: Long('1055541632')` and `station_code: '21952'`. Predict 0 or 1 for each, then run:
```js
db.stations.countDocuments({ _id: 1055541632 })        // a JS number vs a stored Long
db.stations.countDocuments({ station_code: 21952 })
db.stations.countDocuments({ station_code: '21952' })
```
Explain the three results in one sentence each. (This is the most common "my query returns nothing" bug in real projects.)

### 1.4 Completion — arrays of sub-documents
Take the first poll at or after Tuesday 08:00 Paris time:
```js
const poll = db.status.findOne({ polled_at: { $gte: ISODate('2026-11-17T07:00:00Z') } }, { polled_at: 1 },
                               { sort: { polled_at: 1 } }).polled_at
```
How many stations had **at least 5 e-bikes** at that poll? Write it **twice**:
```js
// (a) with $elemMatch: both conditions on the SAME array element
db.status.countDocuments({ polled_at: poll, bike_types: { $elemMatch: { ??? } } })
// (b) with dotted paths
db.status.countDocuments({ polled_at: poll, 'bike_types.type': 'ebike', 'bike_types.count': { $gte: 5 } })
```
✅ (a) 99. 🤔 (b) gives a **bigger** number: which documents does (b) match wrongly? Find one example.
✅ At that poll, 10 stations had 0 bikes (write the query).

### 1.5 Completion — create, update, delete
Users report problems at stations. Create a `reports` collection:
```js
const st = db.stations.findOne({ name: 'Gare Montparnasse - Arrivée' })
const r = db.reports.insertOne({ station_id: st._id, kind: 'broken_dock', dock: 12,
                                 reported_at: new Date(), votes: 1, comments: [] })
db.reports.insertMany([ /* ??? one 'dirty_bike' report at the same station, one 'broken_dock' (dock 3) at station 1055541632 */ ])
```
Then, one statement each:
1. On report `r.insertedId`: add 1 vote (`$inc`), append the comment `{by: 'anon', text: 'still broken at 09:00'}` (`$push`) and set `status: 'confirmed'` (`$set`).
2. "Vote for dock 7 at Gare Montparnasse - Arrivée": if no report exists for that dock, create it with `votes: 1` (one `updateOne` with `upsert: true`; use `$setOnInsert` for the fields that only make sense at creation).
3. Set `priority: 'high'` on every `broken_dock` report. ✅ `modifiedCount: 3`
4. Delete every `dirty_bike` report. ✅ `deletedCount: 1`

⚠ Old tutorials (and old slides) use `insert`, `update`, `remove`, `save`, `count`, `ensureIndex`: they were **removed** from the current shell API. Use `insertOne/insertMany`, `updateOne/updateMany/replaceOne`, `deleteOne/deleteMany`, `countDocuments`, `createIndex`.

### 1.6 Worked example — update with an aggregation pipeline
Part 3 needs a GeoJSON point per station. Build it from `lon` / `lat` inside the database (note the `[ ]` around the update: it is a pipeline, so `'$lon'` means "the value of the field"):
```js
db.stations.updateMany({}, [ { $set: { location: { type: 'Point', coordinates: ['$lon', '$lat'] } } } ])
db.stations.findOne({}, { name: 1, location: 1 })
```
✅ `matchedCount: 198`. 🤔 Why longitude **first**?

📊 **Progress:** `python3 student/check.py 1`.

---

## Part 2 — Aggregation pipeline (45 min)
A pipeline is a list of stages; each stage receives the documents of the previous one. Read it like a SQL query written in execution order: `$match` ≈ WHERE, `$group` ≈ GROUP BY, `$project`/`$set` ≈ SELECT, `$sort`, `$limit`, `$lookup` ≈ LEFT OUTER JOIN.

### 2.1 Worked example — when are stations empty?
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
✅ First line: hour 9, 502 empty observations out of 4 740 (10.6%). 🤔 Remove the `timezone` option: what changes, and why is that a classic bug in dashboards?

### 2.2 Completion — find the duplicates
The feed sometimes sends the same poll twice (a retry). Count the (station, poll time) pairs seen more than once, and how many **extra** documents that makes:
```js
db.status.aggregate([
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, n: { ??? }, files: { $addToSet: '$source_file' } } },
  { $match: { ??? } },
  { $group: { _id: null, duplicate_keys: { $sum: 1 }, extra_docs: { ??? }, example_files: { $first: '$files' } } }
])
```
✅ 2 400 duplicate keys, 2 400 extra documents. Look at `example_files`: where do the duplicates come from?

### 2.3 Completion — `$lookup` and `$unwind`: join the reference data
(a) Which `station_id` values of `status` have **no** station in `stations`? Group first (200 ids), then join:
```js
db.status.aggregate([
  { $group: { _id: '$station_id', obs: { $sum: 1 } } },
  { $lookup: { from: 'stations', localField: '_id', foreignField: '_id', as: 'ref' } },
  { $match: { ??? } },                       // the join found nothing
])
```
✅ 2 orphan stations, 570 observations each. 🤔 Why group **before** the `$lookup` instead of joining 114 000 documents?

(b) Join every status document to its station, `$unwind` the `ref` array, and count in **one** `$group`: the documents joined, the documents with `num_bikes_available < 0`, and those with more bikes than the station `capacity` (`$gt: ['$num_bikes_available', '$ref.capacity']`).
✅ 112 860 joined, 20 negative, 14 over capacity. 🤔 Where did the orphans go during `$unwind`? Which option would keep them?

### 2.4 Completion — `$unwind` an array
At the Tuesday 08:00 poll (`ISODate('2026-11-17T07:00:20Z')`), how many e-bikes and mechanical bikes are available in the whole network? `$match` the poll, `$unwind` `bike_types`, `$group` by type and `$sum` the counts.
✅ 1 124 e-bikes, 1 709 mechanical.

### 2.5 Completion — `$bucket`
Count the stations per capacity band [0, 20), [20, 30), [30, 40), [40, 50), [50, 100) with their average capacity:
```js
db.stations.aggregate([
  { $bucket: { groupBy: ???, boundaries: [0, 20, 30, 40, 50, 100], default: 'other',
               output: { stations: { $sum: 1 }, avg_capacity: { ??? } } } }
])
```
✅ 24 / 71 / 55 / 31 / 17 stations. ★ Try `$bucketAuto` with `buckets: 4`: what does it optimise?

### 2.6 Completion — window functions with `$setWindowFields`
A station **becomes empty** when it had bikes at the previous poll and 0 at this one. `$shift` reads a value from another document of the same window (like `LAG()` in SQL, which you used in the relational labs):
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
✅ Top: *Batignolles - Place de Clichy* with 26 events, then *Le Corbusier - Jean Jaurès* (25).
🤔 What is the first `$group` for? What would the duplicates do without it?

★ A 1-hour moving average for station `Long('1055541632')`: `window: { range: [-1, 0], unit: 'hour' }` on `$avg`. ✅ At 07:55 Paris time on Tuesday: 9 bikes, moving average 14.3.

### 2.7 Open task — a "usable station" score (if you are fast; otherwise homework)
The operator calls a station **usable** at a poll when it is renting and returning, has ≥ 1 bike and ≥ 1 free dock. Build a collection `station_daily` with one document per station and day (Paris time): number of valid polls and % usable. Rules: remove duplicates, orphans and impossible values first, and write the result with `$merge` (so that re-running the pipeline updates it instead of duplicating it).
✅ 396 documents (198 stations × 2 days). Which stations are at 0% and why? Is a 0% station a data problem or a real one?

📊 **Progress:** `python3 student/check.py 2`.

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
```js
const SID = Long('1055541632')
const tuesday = { $gte: ISODate('2026-11-16T23:00:00Z'), $lt: ISODate('2026-11-17T23:00:00Z') }
stats(db.status.find({ station_id: SID, polled_at: tuesday }).sort({ polled_at: 1 }))
db.status.createIndex({ station_id: 1, polled_at: 1 })
stats(db.status.find({ station_id: SID, polled_at: tuesday }).sort({ polled_at: 1 }))
```
✅ Before: `SORT <- COLLSCAN`, 114 000 documents examined for 278 returned. After: `FETCH <- IXSCAN`, 278 / 278 / 278.

### 3.2 Completion — the order of a compound index (ESR rule)
Query: every observation of an **empty** station, newest first: `db.status.find({ num_bikes_available: 0 }).sort({ polled_at: -1 })`.
Create three indexes with names (`{ name: 'bikes' }` etc.): `{num_bikes_available: 1}`, `{polled_at: 1}`, `{num_bikes_available: 1, polled_at: 1}`. Force each one with `.hint('name')` and fill the table:

| Index | Plan | keys | docs | In-memory SORT? |
|---|---|---|---|---|
| bikes | | | | |
| time | | | | |
| bikes_time | | | | |

✅ `bikes_time`: 6 367 / 6 367 and no `SORT` stage. `time` examines all 114 000. 🤔 State the **ESR rule** (Equality, Sort, Range) in your own words and say which index the planner picks without a hint. Drop the three indexes afterwards (`db.status.dropIndex('bikes')`…).

### 3.3 Completion — a partial index
Empty observations are ~6% of the data. Index only them:
```js
db.status.createIndex({ polled_at: 1 }, { name: 'empty_only', partialFilterExpression: { ??? } })
stats(db.status.find({ num_bikes_available: 0, polled_at: tuesday }))
stats(db.status.find({ num_bikes_available: 1, polled_at: tuesday }))
db.status.stats().indexSizes
```
✅ The first query uses `empty_only` (3 190 returned), the second does a `COLLSCAN`. 🤔 Why can MongoDB not use the partial index for the second query? Compare the size of `empty_only` with `station_id_1_polled_at_1`.

### 3.4 Completion — a unique index is a data contract
"One observation per station per poll" should be guaranteed by the database:
```js
db.status.createIndex({ station_id: 1, polled_at: 1 }, { unique: true, name: 'one_obs_per_poll' })
```
🤔 Predict, run, read the error. Then delete the extra documents: group by (station, poll), keep one `_id`, collect the others, `deleteMany({ _id: { $in: [...] } })`. Hint: `$sort` on `source_file` first so that you keep the non-`_retry` copy; `{ $slice: ['$ids', 1, 100] }` takes all but the first.
✅ 2 400 deleted, 111 600 documents left. Drop the old non-unique `station_id_1_polled_at_1` (it is now redundant), create the unique index, then try to insert a duplicate: error code **11000**.

### 3.5 Worked example — a TTL index (data that expires)
```js
db.alerts.createIndex({ created_at: 1 }, { expireAfterSeconds: 30 })
db.alerts.insertMany([ { kind: 'empty', created_at: new Date() }, { kind: 'full', created_at: new Date() },
                       { kind: 'kept', note: 'no created_at' } ])
db.alerts.countDocuments()          // 3 ... wait 2 minutes ... 1
```
🤔 Why 2 minutes and not 30 seconds? Why is the third one never deleted? Give one real use of TTL in the Vélib' app.

### 3.6 Completion — geospatial: "nearest station with an e-bike"
```js
db.stations.createIndex({ location: '2dsphere' })
const P = { type: 'Point', coordinates: [2.3210, 48.8412] }     // in front of Gare Montparnasse (approximate)
db.stations.find({ location: { $near: { $geometry: P, $maxDistance: ??? } } }, { _id: 0, name: 1 })   // 1.5 km
```
✅ 7 stations; nearest *Gare Montparnasse - René Mouchotte*.
Then with `$geoNear` (first stage of a pipeline, `distanceField: 'dist_m'`): show the distances. ✅ 222 m and 315 m for the two nearest.
**Completion:** the nearest station that had **at least 3 e-bikes** at the Tuesday 08:00 poll: `$geoNear` then a `$lookup` with a `pipeline` on `status` (`$match` the poll and an `$elemMatch` on `bike_types`), keep the stations whose lookup is not empty, `$limit: 1`.
✅ *Gare Montparnasse - René Mouchotte*, 222 m, 4 e-bikes. 🤔 Why are distances in **metres** here, while old tutorials used `$center` in degrees?

📊 **Progress:** `python3 student/check.py 3`.

---

## Part 4 — Schema design (30 min)
The question is never "what does the data look like?" but **"which queries must be fast, and how does the data grow?"**

### 4.1 Discussion — embed or reference? (5 min, pairs)
Option A: one document per station with an array of all its polls. Option B (what we have): stations and status in two collections.
Compute: polls per station in 2 days (`countDocuments`), average status document size (`db.status.stats().avgObjSize`), size of one station document **after one year** in option A.
✅ 558 polls, ~345 bytes, ≈ 35 MB per station per year: above the **16 MB** BSON document limit, and every new poll rewrites a growing document. 🤔 Give one case where embedding *is* the right choice in this domain (hint: the `reports` comments, the `bike_types` array).

### 4.2 Completion — the bucket pattern
One document per **station and hour**, the measures embedded in an array (12 per hour), plus pre-computed min / max / sum:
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
✅ 9 600 bucket documents (200 stations × 48 hours).

### 4.3 Worked example — a native time-series collection
MongoDB can do the bucketing for you (and compress it):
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
✅ 111 600 measurements. (`$merge` into a time-series collection is refused: try it and read the error.)

### 4.4 Completion — same question, three designs
Average bikes per hour for station `Long('1055541632')` on Tuesday 07:00–10:00 Paris (`06:00Z`–`09:00Z`), on `status`, on `status_hourly` (no `$group` needed: `sum_bikes / n`) and on `status_ts`.
✅ The three designs give the **same** three hourly averages: 14.3 (07:00), 1.3 (08:00) and 0 (09:00).
Then compare the storage (run `db.adminCommand({ fsync: 1 })` first so that the sizes are on disk):
```js
['status', 'status_hourly', 'status_ts'].map(c => { const s = db.getCollection(c).aggregate([{ $collStats: { storageStats: {} } }]).next().storageStats;
  return { c, data_KB: Math.round(s.size / 1024), storage_KB: Math.round(s.storageSize / 1024), index_KB: Math.round(s.totalIndexSize / 1024) } })
```
✅ Orders of magnitude (exact values vary): `status` ≈ 7 500 KB, `status_hourly` ≈ 1 500 KB, `status_ts` < 100 KB on disk. 🤔 What do you lose with the bucket pattern and with the time-series collection? (Think about updating one measurement and about unique constraints.)

### 4.5 Completion — schema validation (the database enforces the contract)
"Schemaless" is a default, not an obligation. Create `status_checked` with a `$jsonSchema` validator: `station_id` is a `long`, `polled_at` a `date`, `num_bikes_available` and `num_docks_available` are `int` ≥ 0, all four required.
Try to insert a good document, then one with `-1` bikes, one with `'3'` (string), one without `num_docks_available`. ✅ The last three fail with code **121**.
★ Use the same `$jsonSchema` in a `$match` on `status`: how many documents would be rejected? ✅ 18.

📊 **Progress:** `python3 student/check.py 4`.

---

## Part 5 — Transactions, replica set, change streams (20 min)

**In one paragraph.** A write to **one document** is always atomic in MongoDB (that is why embedding often removes the need for transactions). Since 4.0, **multi-document transactions** give all-or-nothing across documents and collections, with snapshot isolation; they need a **replica set**, cost more and should stay short. The **write concern** says when a write is acknowledged: `w: 1` (the primary has it), `w: 'majority'` (default since 5.0: a majority of members has it, so it survives a failover), `j: true` (written to the on-disk journal). The **read concern** says what a read may see: `local` (default: the latest data on this node, possibly rolled back later), `majority` (only data acknowledged by a majority), `snapshot` (inside transactions). Session 8's quorum rule *R + W > N* is exactly this trade-off.

### 5.1 Completion — a transaction: renting a bike
Build `live` (the state of each station at the Tuesday 08:00 poll) and an empty `trips` collection:
```js
db.status.aggregate([ { $match: { polled_at: ISODate('2026-11-17T07:00:20Z') } },
  { $project: { _id: '$station_id', bikes: '$num_bikes_available', docks: '$num_docks_available' } }, { $out: 'live' } ])
db.createCollection('trips')
```
Renting = decrement `bikes`, increment `docks` **and** insert a trip, all or nothing:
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
Rent at `Long('1055541632')` (6 bikes) and at an empty station (`db.live.findOne({ bikes: 0 })`). ✅ One commit, one abort, **one** trip in `trips`. 🤔 The trip of the aborted rental was inserted *before* the error: where is it?

### 5.2 Worked example — write concern
```js
db.runCommand({ insert: 'trips', documents: [{ user: 'carol' }], writeConcern: { w: 'majority', j: true } })
db.runCommand({ insert: 'trips', documents: [{ user: 'dave' }], writeConcern: { w: 3, wtimeout: 2000 } })
db.trips.countDocuments({ user: 'dave' })
```
✅ The second fails (`Not enough data-bearing nodes`: we have a one-node replica set) **but dave's trip is there**. 🤔 What does a write-concern error mean, then? What should the application do?

### 5.3 Teacher demo (projector) — failover
`docker compose --profile rs up -d` starts two more members; `rs.add()` them, write with `w: 3`, read from a secondary (`readPref('secondary')`), then `rs.stepDown()`: a secondary is elected primary within seconds and the shell (connected with `?replicaSet=rs0`) follows it. Write down: how long was the cluster without a primary? What happens to writes sent during that time? *(Script: `solutions/part5_replica_set.js`; you can replay it at home.)*

### 5.4 Completion — change streams: the database as an event log
Open a **second terminal** (`docker compose exec mongo1 mongosh velib`) and start a listener for 60 s:
```js
db.createCollection('events')
const cs = db.events.watch([ { $match: { operationType: { $in: ['insert', 'update'] } } } ], { fullDocument: 'updateLookup' })
for (let i = 0; i < 300; i++) { const e = cs.tryNext(); if (e) printjson({ op: e.operationType, doc: e.fullDocument, token: e._id }); else sleep(200) }
```
In the first terminal: insert `{ _id: 1, kind: 'empty' }`, insert `{ _id: 2, kind: 'full' }`, update `_id: 1` to `kind: 'refilled'`, delete `_id: 2`.
✅ The listener prints 3 events (the delete is filtered out). Copy the `token` of the first event, restart a listener with `db.events.watch([...], { resumeAfter: <token> })`: ✅ it replays the 2 events that followed.
🤔 **Bridge to the Kafka session.** Map these words: resume token ↔ ?; oplog window ↔ ?; `watch()` filter ↔ ? (Kafka: *consumer offset*, *topic retention*, *consumer-side filtering / topic per event type*). What can Kafka do that a change stream cannot (several independent consumers replaying weeks of history, producers other than MongoDB…)? This is exactly how a MongoDB *source connector* feeds Kafka.

📊 **Progress:** `python3 student/check.py 5`.

---

## Contrast box — the same question in PostgreSQL `JSONB` (teacher demo, or ★ at home)
`docker compose --profile pg up -d --wait` starts PostgreSQL 18 with the **raw poll files stored as they are** (one `jsonb` row per file, `tools/pg_load_velib.sql`). The "became empty" question of 2.6, in SQL:
```sql
WITH dedup AS (
  SELECT DISTINCT ON (station_id, polled_at) station_id, polled_at, num_bikes_available AS bikes
  FROM status WHERE is_renting ORDER BY station_id, polled_at),          -- status = a view: jsonb_array_elements(doc->'data'->'stations')
w AS (SELECT station_id, bikes, lag(bikes) OVER (PARTITION BY station_id ORDER BY polled_at) AS prev FROM dedup)
SELECT s.name, count(*) AS became_empty FROM w JOIN stations s USING (station_id)
WHERE bikes = 0 AND prev > 0 GROUP BY s.name ORDER BY became_empty DESC, s.name LIMIT 5;
```
(`docker compose exec postgres psql -U postgres -d velib`. The first start loads the JSON files, about 30 s: `--wait` returns only when the data is ready. Without `--wait`, `relation "status" does not exist` just means "not loaded yet, wait and retry".) Same 5 stations, same counts (26, 25, 20, 19, 18). `JSONB` also has containment (`doc @> '{"data": {"stations": [{"station_id": 1055541632, "num_bikes_available": 0}]}}'`, served by a GIN index) and JSONPath (`doc @? '$.data.stations[*] ? (@.num_bikes_available < 0)'`).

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
