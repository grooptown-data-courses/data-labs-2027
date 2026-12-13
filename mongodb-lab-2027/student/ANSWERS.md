# MongoDB lab: answers (open only after you tried)

One answer per 🤔 question and per step of `LAB.md`, with the same ids as `student/my_answers.py` and `student/check.py`. Click a line to open it.
**Try first**: write your answer in `student/my_answers.py`, run `python3 student/check.py`, read the hint of each ✗; then compare here. Nothing in this lab is graded, but the 🤔 questions come back in the final exam.
Numbers come from the reference run (MongoDB 9.0.8, mongosh 2.14.2, the lab dataset). Storage sizes change a little from one run to another.

**Helpers used by the code blocks below.** The blocks are the reference solution; paste this once in each
`mongosh` session (`docker compose exec mongo1 mongosh velib`) before you run one of them:

```js
db = db.getSiblingDB('velib');
const show = (label, value) => { print(`\n### ${label}`); printjson(value); };
const TZ = 'Europe/Paris';
const SID = Long('1055541632');
const day2 = { $gte: ISODate('2026-11-16T23:00:00Z'), $lt: ISODate('2026-11-17T23:00:00Z') };  // Tuesday, Paris
const q = () => db.status.find({ station_id: SID, polled_at: day2 }).sort({ polled_at: 1 });
// Compact summary of an explain("executionStats") — the 5 numbers to read every time
function stats(cursorOrAgg) {
  const e = cursorOrAgg.explain('executionStats');
  const s = e.executionStats;
  const stages = [];
  (function walk(p) {
    if (!p) return;
    stages.push(p.stage + (p.indexName ? `(${p.indexName})` : ''));
    walk(p.inputStage);
    (p.inputStages || []).forEach(walk);
  })(e.queryPlanner.winningPlan.queryPlan || e.queryPlanner.winningPlan);
  return { plan: stages.join(' <- '), nReturned: s.nReturned, totalKeysExamined: s.totalKeysExamined,
           totalDocsExamined: s.totalDocsExamined };
}
```

## Warm-up quiz (session 8)

<details><summary>W1: what a CP system gives up during a partition</summary>
<!-- answer: written -->

**b) Availability.** During a network partition a CP system keeps every answer consistent, so the side that cannot reach a majority refuses writes (or reads) instead of answering with possibly wrong data. Session 8 put **MongoDB on the CP side, with a star**: the consistency mode can change. With `w: 'majority'` and reads from the primary it behaves CP; with `w: 1`, `readPreference: 'secondary'` and `readConcern: 'local'` it answers faster but can return stale or later rolled-back data (closer to AP). Part 5 shows these settings.
</details>

<details><summary>W2: one benefit and one cost of the PEOPLE + CAR document</summary>
<!-- answer: written -->

**b)** Benefit: **one read** returns the person with all their cars, no join, and the write of one person is atomic (one document). Cost: the car data is **repeated** inside each owner, so a change to a car model must be written in many documents, and a question about cars alone ("all Bentleys") must scan inside every person (or needs its own index on `cars.model`). Part 4 is exactly this trade-off on the station data.
</details>

<details><summary>W3: N = 3, W = 2, R = 1, can a read be stale?</summary>
<!-- answer: written -->

**b) Yes.** The quorum rule is **R + W > N**: then every read set overlaps every write set in at least one node that has the latest value. Here R + W = 3, not > 3: a write acknowledged by nodes 1 and 2 can be followed by a read that asks only node 3, which missed it. With R = 2 (or W = 3) the read is always fresh.
</details>

## Part 1: first look and CRUD

<details><summary>Q1.1a: which types, and why <code>station_id</code> is a <code>Long</code></summary>
<!-- answer: written -->

`station_id` is `Long`, `polled_at` and `last_reported` are `ISODate` (BSON date), `is_installed` / `is_renting` / `is_returning` are `Boolean`; the counters are plain 32-bit `int`, `station_code` is a string.
**c)** The largest `station_id` (`db.status.find().sort({station_id: -1}).limit(1)`) is **20 699 589 412**, above 2 147 483 647, the maximum of a 32-bit integer: the loader stores every id as a 64-bit `Long` so that all ids have the **same** type (a mixed `int` / `long` field still compares by value, but it makes schemas, validators and drivers fragile; see 4.5).
</details>

<details><summary>Q1.1b: <code>polled_at</code> 23:00:24Z in a file called 20261116T000000</summary>
<!-- answer: written -->

**b) Not a bug.** BSON dates are always stored in **UTC** (the `Z`). The file name is the Paris local time of the poll: 00:00 on 16/11 in Paris = 23:00 on 15/11 in UTC (UTC+1 in November). Convert to local time only at display time (the `timezone` option of 2.1).
</details>

<details><summary>Q1.1c: why the loader reshaped <code>bike_types</code></summary>
<!-- answer: written -->

**c)** In the source shape `[{"mechanical": 18}, {"ebike": 9}]` the **type is a key name**, so "at least 5 e-bikes" is `{'bike_types.ebike': {$gte: 5}}`, and a new bike type means new field names, new queries and new indexes. In the shape `[{type: 'ebike', count: 9}]` the field names are fixed and the type is a **value**: one query works for every type, `{bike_types: {$elemMatch: {type: 'ebike', count: {$gte: 5}}}}`, served by one index on `{'bike_types.type': 1, 'bike_types.count': 1}`. This is the "attribute pattern" of the MongoDB data-modelling guide.
</details>

<details><summary>Step 1.2: the five biggest stations</summary>

```js
db.stations.find({ capacity: { $gte: 50 } }, { _id: 0, name: 1, capacity: 1 }).sort({ capacity: -1, name: 1 }).limit(5)
db.stations.countDocuments({ capacity: { $gte: 50 } })      // 17
```
First three: *Bois de Vincennes.*, *Cordelières - Arago*, *Jourdan - Stade Charléty* (60 each, ties sorted by name), then 59 and 58. Without `name: 1` in the sort the order of the ties is not guaranteed.
</details>

<details><summary>Q1.3: BSON is typed, the three counts</summary>

```js
show('1.3 a) by numeric _id (JS number vs stored Long)', db.stations.countDocuments({ _id: 1055541632 }));
show('1.3 b) station_code as a number', db.stations.countDocuments({ station_code: 21952 }));
show('1.3 c) station_code as a string', db.stations.countDocuments({ station_code: '21952' }));
```

**1, 0, 1.**
- `{_id: 1055541632}` → **1**: numbers compare **by value** across `int`, `long` and `double`, so the JS number matches the stored `Long`.
- `{station_code: 21952}` → **0**: `station_code` is stored as a **string**; a number never equals a string, MongoDB does not convert.
- `{station_code: '21952'}` → **1**: same type, same value.

The classic bug: an id read from a CSV or a URL is a string while the database holds a number (or the reverse), and the query silently returns nothing.
</details>

<details><summary>Q1.4 and Q1.4b: <code>$elemMatch</code> vs dotted paths</summary>

```js
const t = ISODate('2026-11-17T07:00:00Z');   // Tuesday 08:00 Paris time
const poll = db.status.findOne({ polled_at: { $gte: t } }, { polled_at: 1 }, { sort: { polled_at: 1 } }).polled_at;
show('1.4 first poll at/after Tue 08:00 Paris', poll);
show('1.4 a) $elemMatch: an ebike entry with count >= 5', db.status.countDocuments({
  polled_at: poll, bike_types: { $elemMatch: { type: 'ebike', count: { $gte: 5 } } } }));
show('1.4 b) dotted paths (conditions may hit DIFFERENT elements)', db.status.countDocuments({
  polled_at: poll, 'bike_types.type': 'ebike', 'bike_types.count': { $gte: 5 } }));
show('1.4 c) stations with 0 bikes at that poll', db.status.countDocuments({ polled_at: poll, num_bikes_available: 0 }));
```

(a) `bike_types: { $elemMatch: { type: 'ebike', count: { $gte: 5 } } }` → **99**: both conditions on the **same** element.
(b) the dotted query gives **147**.
**Q1.4b: c)** With dotted paths each condition may be satisfied by a **different** element: `'bike_types.type': 'ebike'` is true when *some* element is the e-bike entry, `'bike_types.count': {$gte: 5}` is true when *some* element has a count ≥ 5. A station with 2 e-bikes and 12 mechanical bikes matches (b). Example: `db.status.findOne({polled_at: poll, 'bike_types.type': 'ebike', 'bike_types.count': {$gte: 5}, bike_types: {$not: {$elemMatch: {type: 'ebike', count: {$gte: 5}}}}})`.
At that poll **10** stations had 0 bikes: `db.status.countDocuments({ polled_at: poll, num_bikes_available: 0 })`.
</details>

<details><summary>Step 1.5: create, update, upsert, delete</summary>

```js
db.reports.insertMany([
  { station_id: st._id, kind: 'dirty_bike', reported_at: new Date(), votes: 1, comments: [] },
  { station_id: Long('1055541632'), kind: 'broken_dock', dock: 3, reported_at: new Date(), votes: 1, comments: [] } ])
// 1. one statement, three operators
db.reports.updateOne({ _id: r.insertedId },
  { $inc: { votes: 1 }, $push: { comments: { by: 'anon', text: 'still broken at 09:00' } }, $set: { status: 'confirmed' } })
// 2. upsert: the filter fields become the new document; $setOnInsert only on creation
db.reports.updateOne({ station_id: st._id, kind: 'broken_dock', dock: 7 },
  { $inc: { votes: 1 }, $setOnInsert: { reported_at: new Date(), comments: [] } }, { upsert: true })
// 3. and 4.
db.reports.updateMany({ kind: 'broken_dock' }, { $set: { priority: 'high' } })   // modifiedCount: 3 (docks 12, 3, 7)
db.reports.deleteMany({ kind: 'dirty_bike' })                                     // deletedCount: 1
```
Why `$inc` and not `$set: {votes: 1}` in the upsert: run the same statement a second time, the existing report gets one more vote instead of being reset. Why `$setOnInsert`: `reported_at` is the time of the **first** report, it must not move when someone votes later.
</details>

<details><summary>Q1.6: update with a pipeline, longitude first</summary>

```js
const u4 = db.stations.updateMany({}, [{ $set: { location: { type: 'Point', coordinates: ['$lon', '$lat'] } } }]);
show('1.6 stations matched (modified = 0 on a second run)', u4.matchedCount);
show('1.6 one station after the update', db.stations.findOne({ _id: Long('1055541632') }, { _id: 0, name: 1, location: 1 }));
```

`matchedCount: 198`. The `[ ]` makes the update an aggregation pipeline, so `'$lon'` is the **value** of the field (in a classic update it would be the literal string "$lon").
**a)** GeoJSON (RFC 7946) writes positions as **[x, y] = [longitude, latitude]**, like a math graph. Maps and GPS apps usually *display* "lat, lon", which is why swapping them is a frequent bug: a point at [48.84, 2.32] is in the Indian Ocean off Somalia, not in Paris.
</details>

## Part 2: aggregation pipeline

<details><summary>Q2.1: remove the <code>timezone</code> option</summary>
<!-- answer: written -->

**b)** `$hour` then works in **UTC**: the same 502 / 4 740 line now says **hour 8** instead of 9, and every hour of the profile shifts by one (by two in summer). A dashboard that groups by UTC hour shows the morning rush at the wrong time for the users. Store UTC, convert at the edge, and always say which time zone a chart uses.
</details>

<details><summary>Q2.2: the duplicates</summary>

```js
show('2.2 duplicate keys and extra documents', db.status.aggregate([
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, n: { $sum: 1 }, files: { $addToSet: '$source_file' } } },
  { $match: { n: { $gt: 1 } } },
  { $sort: { '_id.t': 1, '_id.s': 1 } },                       // fixed order: $first is then always the same pair
  { $group: { _id: null, duplicate_keys: { $sum: 1 }, extra_docs: { $sum: { $subtract: ['$n', 1] } },
              example_files: { $first: { $sortArray: { input: '$files', sortBy: 1 } } } } },   // $addToSet has no order
  { $project: { _id: 0 } },
]).toArray());
```
2 400 duplicate keys, 2 400 extra documents (each key is seen exactly twice).
**b)** `example_files` = `station_status_20261116T003000.json` and `station_status_20261116T003000_retry.json`: the feed **re-sent the same poll** (a retry after a timeout), and the loader stored both. Classic at-least-once delivery: deduplicate on the business key (station, poll time), never on `_id`.
</details>

<details><summary>Q2.3a: orphans, and why group before the <code>$lookup</code></summary>

```js
show('2.3 a) station ids in status without a reference station (orphans)', db.status.aggregate([
  { $group: { _id: '$station_id', obs: { $sum: 1 } } },
  { $lookup: { from: 'stations', localField: '_id', foreignField: '_id', as: 'ref' } },
  { $match: { ref: { $size: 0 } } },
  { $project: { _id: 0, station_id: '$_id', obs: 1 } },
  { $sort: { station_id: 1 } },
]).toArray());
show('2.3 b) quality problems (after the join, duplicates included)', db.status.aggregate([
  { $lookup: { from: 'stations', localField: 'station_id', foreignField: '_id', as: 'ref' } },
  { $unwind: '$ref' },                       // drops the orphans (preserveNullAndEmptyArrays: false)
  { $group: { _id: null,
      joined: { $sum: 1 },
      negative: { $sum: { $cond: [{ $lt: ['$num_bikes_available', 0] }, 1, 0] } },
      over_capacity: { $sum: { $cond: [{ $gt: ['$num_bikes_available', '$ref.capacity'] }, 1, 0] } } } },
  { $project: { _id: 0 } },
]).toArray());
```

`{ $match: { ref: { $size: 0 } } }` (or `{ ref: [] }`) → 2 orphan station ids, 570 observations each (they are in the feed but not in the reference file).
**b)** After the `$group` only **200** documents enter the `$lookup`, so 200 index lookups on `stations._id` instead of 114 000. Same answer, about 570 times less work. General rule: reduce (filter, group) **before** joining.
</details>

<details><summary>Q2.3b: quality counts after the join, and where the orphans went</summary>

```js
db.status.aggregate([
  { $lookup: { from: 'stations', localField: 'station_id', foreignField: '_id', as: 'ref' } },
  { $unwind: '$ref' },
  { $group: { _id: null, joined: { $sum: 1 },
      negative: { $sum: { $cond: [{ $lt: ['$num_bikes_available', 0] }, 1, 0] } },
      over_capacity: { $sum: { $cond: [{ $gt: ['$num_bikes_available', '$ref.capacity'] }, 1, 0] } } } } ])
```
112 860 joined (= 114 000 − 2 × 570), 20 negative, 14 over capacity.
The orphans **disappeared** at `$unwind`: unwinding an empty array produces no document (an inner join). `{ $unwind: { path: '$ref', preserveNullAndEmptyArrays: true } }` keeps them (a left outer join, `ref` missing).
</details>

<details><summary>Step 2.4: bikes by type at Tuesday 08:00</summary>

```js
db.status.aggregate([ { $match: { polled_at: ISODate('2026-11-17T07:00:20Z') } }, { $unwind: '$bike_types' },
  { $group: { _id: '$bike_types.type', bikes: { $sum: '$bike_types.count' } } } ])
```
1 124 e-bikes, 1 709 mechanical.
</details>

<details><summary>Step 2.5 and Q2.5 ★: <code>$bucket</code> and <code>$bucketAuto</code></summary>

```js
show('2.5 stations per capacity band', db.stations.aggregate([
  { $bucket: { groupBy: '$capacity', boundaries: [0, 20, 30, 40, 50, 100], default: 'other',
               output: { stations: { $sum: 1 }, avg_capacity: { $avg: '$capacity' } } } },
  { $set: { avg_capacity: { $round: ['$avg_capacity', 1] } } },
]).toArray());
```

`groupBy: '$capacity'`, `avg_capacity: { $avg: '$capacity' }` → 24 / 71 / 55 / 31 / 17 stations.
**Q2.5 b)** `$bucketAuto` chooses the boundaries itself so that the buckets hold **about the same number of documents** (quantiles): with 4 buckets you get 55 / 51 / 51 / 41 stations, boundaries 15, 24, 31, 41, 60. `$bucket` = fixed boundaries chosen by you (equal meaning), `$bucketAuto` = balanced counts (equal sizes).
</details>

<details><summary>Q2.6: became empty, and the first <code>$group</code></summary>

```js
show('2.6 a) top 5 stations by number of "became empty" events', db.status.aggregate([
  { $match: { is_renting: true } },
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, bikes: { $first: '$num_bikes_available' } } },   // dedup
  { $setWindowFields: {
      partitionBy: '$_id.s', sortBy: { '_id.t': 1 },
      output: { prev: { $shift: { output: '$bikes', by: -1 } } } } },
  { $match: { bikes: 0, prev: { $gt: 0 } } },
  { $group: { _id: '$_id.s', became_empty: { $sum: 1 } } },
  { $lookup: { from: 'stations', localField: '_id', foreignField: '_id', as: 'ref' } },
  { $project: { _id: 0, station: { $first: '$ref.name' }, became_empty: 1 } },
  { $sort: { became_empty: -1, station: 1 } },
  { $limit: 5 },
]).toArray());
show('2.6 b) 1-hour moving average of bikes, station 1055541632, Tue 07:00-08:00 Paris', db.status.aggregate([
  { $match: { station_id: Long('1055541632') } },
  { $group: { _id: '$polled_at', bikes: { $first: '$num_bikes_available' } } },
  { $setWindowFields: { sortBy: { _id: 1 },
      output: { avg_1h: { $avg: '$bikes', window: { range: [-1, 0], unit: 'hour' } } } } },
  { $match: { _id: { $gte: ISODate('2026-11-17T06:00:00Z'), $lt: ISODate('2026-11-17T07:00:00Z') } } },
  { $project: { _id: 0, paris_time: { $dateToString: { date: '$_id', format: '%H:%M', timezone: TZ } },
                bikes: 1, avg_1h: { $round: ['$avg_1h', 1] } } },
]).toArray());
```
Top: *Batignolles - Place de Clichy* 26, *Le Corbusier - Jean Jaurès* 25.
**b)** The first `$group` keeps **one document per (station, poll)**: it removes the retry duplicates of 2.2. Without it, a duplicated poll gives two consecutive documents with the same time: the second one has `prev` = the bikes of the **same** poll, so a "became empty" event at a duplicated poll is lost (its `prev` is 0), and the window order between the two copies is not defined. Deduplicate before any window function.
★ Moving average: `$avg` with `window: { range: [-1, 0], unit: 'hour' }` after a `$setWindowFields` sorted by time → at 07:55 Paris on Tuesday, 9 bikes, 1-hour average 14.3.
</details>

<details><summary>Step 2.7 ★ and Q2.7 ★: the "usable station" score</summary>

```js
db.station_daily.drop();
db.status.aggregate([
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, d: { $first: '$$ROOT' } } },          // dedup
  { $replaceWith: '$d' },
  { $lookup: { from: 'stations', localField: 'station_id', foreignField: '_id', as: 'ref' } },
  { $unwind: '$ref' },                                                                            // orphans out
  { $set: { day: { $dateToString: { date: '$polled_at', format: '%Y-%m-%d', timezone: TZ } },
            valid: { $and: [{ $gte: ['$num_bikes_available', 0] }, { $lte: ['$num_bikes_available', '$ref.capacity'] }] } } },
  { $match: { valid: true } },
  { $group: { _id: { station_id: '$station_id', day: '$day' }, name: { $first: '$ref.name' }, polls: { $sum: 1 },
      usable: { $sum: { $cond: [{ $and: ['$is_renting', '$is_returning',
                                         { $gt: ['$num_bikes_available', 0] }, { $gt: ['$num_docks_available', 0] }] }, 1, 0] } } } },
  { $set: { pct_usable: { $round: [{ $multiply: [100, { $divide: ['$usable', '$polls'] }] }, 1] } } },
  { $merge: { into: 'station_daily', on: '_id', whenMatched: 'replace', whenNotMatched: 'insert' } },
]);
show('2.7 station_daily documents', db.station_daily.countDocuments());
show('2.7 five least usable station-days', db.station_daily.find({}, { _id: 0, name: 1, 'day': '$_id.day', polls: 1, pct_usable: 1 })
  .sort({ pct_usable: 1, name: 1, '_id.day': 1 }).limit(5).toArray());   // day breaks the ties of one station on 2 days
```

One possible pipeline (the reference one): group by (station, poll) and `$replaceWith` (dedup) → `$lookup` + `$unwind` (orphans out) → keep `0 ≤ bikes ≤ capacity` → `$group` by station and Paris day (`$dateToString` with `timezone`), count polls and usable polls (`is_renting && is_returning && bikes > 0 && docks > 0`) → `pct_usable` → `$merge: { into: 'station_daily', on: '_id', whenMatched: 'replace' }`. 396 documents; running it twice still gives 396 (that is the point of `$merge` on a key).
**Q2.7 b)** The 0% station-days (*Cité des Sciences et de l'Industrie*, *Fontainebleau - Edmond Michelet*, *Mairie du 12ème* on Tuesday, *Mahatma Gandhi* both days) have `is_renting: false` and `is_returning: false` on **every** poll of that day: the station was closed (works, event, power cut). That is a **real state** reported by the feed, not a pipeline bug: the score is right. Always look at the raw rows of an extreme value before calling it a data problem. (*Mahatma Gandhi* also reports more bikes than its capacity on some polls: those rows are dropped as impossible values.)
</details>

## Part 3: indexes and `explain`

<details><summary>Step 3.1: one station's day</summary>

```js
show('3.1 before (no index)', stats(q()));
db.status.createIndex({ station_id: 1, polled_at: 1 });
show('3.1 after {station_id: 1, polled_at: 1}', stats(q()));
```

Before: `SORT <- COLLSCAN`, 114 000 documents examined for 278 returned (the whole collection read, then sorted in memory). After `{station_id: 1, polled_at: 1}`: `FETCH <- IXSCAN`, 278 keys / 278 documents / 278 returned, no `SORT`: the index gives the documents already in time order for that station.
</details>

<details><summary>Step 3.2, Q3.2 and Q3.2b: the ESR rule</summary>

```js
// Query: every observation of an EMPTY station, newest first. Three candidate indexes, forced with hint().
const q2 = () => db.status.find({ num_bikes_available: 0 }).sort({ polled_at: -1 });
db.status.createIndex({ num_bikes_available: 1 }, { name: 'bikes' });
db.status.createIndex({ polled_at: 1 }, { name: 'time' });
db.status.createIndex({ num_bikes_available: 1, polled_at: 1 }, { name: 'bikes_time' });
show('3.2 a) {num_bikes_available}: filter OK, sort in memory', stats(q2().hint('bikes')));
show('3.2 b) {polled_at}: sort OK, but every key and document examined', stats(q2().hint('time')));
show('3.2 c) {num_bikes_available, polled_at}: equality then sort', stats(q2().hint('bikes_time')));
show('3.2 d) what the planner picks without a hint', stats(q2()));
['bikes', 'time', 'bikes_time'].forEach((n) => db.status.dropIndex(n));
```

| Index | Plan | keys | docs | In-memory SORT? |
|---|---|---|---|---|
| bikes | `SORT <- FETCH <- IXSCAN(bikes)` | 6 367 | 6 367 | yes |
| time | `FETCH <- IXSCAN(time)` | 114 000 | 114 000 | no |
| bikes_time | `FETCH <- IXSCAN(bikes_time)` | 6 367 | 6 367 | no |

**Q3.2:** without a hint the planner picks **`bikes_time`** (it tries the candidate plans for a short time and keeps the one that returns results with the least work).
**Q3.2b b) Equality, Sort, Range.** In a compound index put first the fields tested with **equality** (`num_bikes_available: 0`): inside one value the keys are already sorted by the next field, so the **sort** field comes next and the sort is free; fields tested with a **range** go last, because a range on an earlier field breaks the order of the following ones. `bikes` filters well but must sort in memory; `time` sorts for free but reads every key to filter.
</details>

<details><summary>Q3.3: the partial index</summary>

```js
db.status.createIndex({ polled_at: 1 }, { name: 'empty_only', partialFilterExpression: { num_bikes_available: 0 } });
show('3.3 a) query that includes the filter -> partial index usable', stats(db.status.find({ num_bikes_available: 0, polled_at: day2 })));
show('3.3 b) query on bikes = 1 -> partial index NOT usable', stats(db.status.find({ num_bikes_available: 1, polled_at: day2 })));
const sizes = db.status.stats().indexSizes;
show('3.3 c) index sizes in bytes (partial vs full) [varies a little]', { empty_only: sizes.empty_only, station_id_1_polled_at_1: sizes.station_id_1_polled_at_1 });
show('3.3 d) documents in the partial index', db.status.countDocuments({ num_bikes_available: 0 }));
```

`partialFilterExpression: { num_bikes_available: 0 }` (or `{ $eq: 0 }`). The first query uses `empty_only` (3 190 returned); the second does a `COLLSCAN`.
**b)** The partial index holds **only** the documents with 0 bikes (6 367 of 114 000). A query for `num_bikes_available: 1` asks for documents that are **not** in it: using it would silently miss them, so the planner may use a partial index only when the query filter implies the index filter. Size: `empty_only` ≈ 86 KB against ≈ 1.5 MB for `station_id_1_polled_at_1` (about 6% of the entries, about 6% of the size).
</details>

<details><summary>Step 3.4 and Q3.4: a unique index is a data contract</summary>

The `createIndex` fails with **E11000 duplicate key error** (code **11000**, `DuplicateKey`): the 2 400 retry duplicates already break the rule.
```js
const extra = db.status.aggregate([
  { $sort: { source_file: 1 } },                     // the non-_retry file sorts first: keep it
  { $group: { _id: { s: '$station_id', t: '$polled_at' }, ids: { $push: '$_id' }, n: { $sum: 1 } } },
  { $match: { n: { $gt: 1 } } },
  { $project: { drop: { $slice: ['$ids', 1, 100] } } }, { $unwind: '$drop' } ]).toArray().map(d => d.drop)
db.status.deleteMany({ _id: { $in: extra } })      // deletedCount: 2400 -> 111 600 left
db.status.dropIndex('station_id_1_polled_at_1')
db.status.createIndex({ station_id: 1, polled_at: 1 }, { unique: true, name: 'one_obs_per_poll' })
```
A duplicate insert now fails with code 11000: the database, not the application, guarantees "one observation per station per poll". The unique index also serves the queries of 3.1, so the old one is redundant.
</details>

<details><summary>Q3.5: TTL index</summary>
<!-- answer: written -->

**b)** Expired documents are not deleted at the exact second: a background task (the TTL monitor) runs **every 60 seconds** and deletes the documents whose date is older than `expireAfterSeconds`, so a 30-s TTL takes between 30 s and about 90 s; wait 2 minutes to be safe. The third document has **no `created_at`** (or a non-date value): it is not in the index and never expires. Real use in the Vélib' app: alerts or "station empty" notifications that expire, user sessions, one-time codes, cached nearest-station answers, raw polls kept for 30 days.
</details>

<details><summary>Step 3.6 and Q3.6: geospatial</summary>

```js
db.stations.createIndex({ location: '2dsphere' });
const P = { type: 'Point', coordinates: [2.3210, 48.8412] };   // in front of Gare Montparnasse (approximate)
show('3.6 a) $near: stations within 1.5 km, nearest first', db.stations
  .find({ location: { $near: { $geometry: P, $maxDistance: 1500 } } }, { _id: 0, name: 1 }).toArray());
show('3.6 b) $geoNear with distances (m)', db.stations.aggregate([
  { $geoNear: { near: P, distanceField: 'dist_m', maxDistance: 1500 } },
  { $project: { _id: 0, name: 1, dist_m: { $round: ['$dist_m', 0] } } },
]).toArray());
show('3.6 c) nearest station with >= 3 ebikes at Tue 08:00', db.stations.aggregate([
  { $geoNear: { near: P, distanceField: 'dist_m', maxDistance: 3000 } },
  { $lookup: { from: 'status', localField: '_id', foreignField: 'station_id', as: 'now',
      pipeline: [ { $match: { polled_at: ISODate('2026-11-17T07:00:20Z'),
                              bike_types: { $elemMatch: { type: 'ebike', count: { $gte: 3 } } } } } ] } },
  { $match: { now: { $ne: [] } } },
  { $limit: 1 },
  { $project: { _id: 0, name: 1, dist_m: { $round: ['$dist_m', 0] }, bike_types: { $first: '$now.bike_types' } } },
]).toArray());
show('3.6 d) without a 2dsphere index $near fails (on a copy)', (() => {
  db.stations_noidx.drop();
  db.stations.aggregate([{ $out: 'stations_noidx' }]);
  try { db.stations_noidx.find({ location: { $near: { $geometry: P } } }).toArray(); return 'no error'; }
  catch (e) { return e.codeName; } finally { db.stations_noidx.drop(); }
})());
show('3.x final indexes on status', db.status.getIndexes().map((i) => i.name));
```

`$maxDistance: 1500` (metres) → 7 stations, nearest *Gare Montparnasse - René Mouchotte*. With `$geoNear` (`near: P, distanceField: 'dist_m', spherical: true`, first stage): 222 m and 315 m. Completion (full pipeline in the code block above): `$geoNear` → `$lookup: { from: 'status', localField: '_id', foreignField: 'station_id', as: 'now', pipeline: [ { $match: { polled_at: ISODate('2026-11-17T07:00:20Z'), bike_types: { $elemMatch: { type: 'ebike', count: { $gte: 3 } } } } } ] }` → `$match: { now: { $ne: [] } }` → `$limit: 1`: *Gare Montparnasse - René Mouchotte*, 222 m, 4 e-bikes.
**Q3.6 a)** A `2dsphere` index models the Earth as a **sphere**: GeoJSON points, distances computed along the surface, in **metres**. The old `2d` index and `$center` worked on a flat plane in the units of the coordinates (degrees), and one degree of longitude is not the same distance at every latitude (≈ 73 km in Paris, ≈ 111 km at the equator).
</details>

## Part 4: schema design

<details><summary>Q4.1: embed or reference</summary>
<!-- answer: written -->

558 polls per station in 2 days, ≈ 345 bytes per status document → 558 / 2 × 365 × 345 B ≈ 35 MB per station per year: above the **16 MB** document limit, and every poll would rewrite a growing document.
**b)** Embed what is **small, bounded and always read with its parent**: the `bike_types` array inside a poll (2 elements), the `comments` of one report (a few, shown with the report), the address of a station. Reference what **grows without bound** or is read on its own (the polls of a station, the trips of a user).
</details>

<details><summary>Step 4.2: the bucket pattern</summary>

```js
db.status_hourly.drop();
db.status.aggregate([
  { $sort: { station_id: 1, polled_at: 1 } },
  { $group: {
      _id: { station_id: '$station_id', hour: { $dateTrunc: { date: '$polled_at', unit: 'hour' } } },
      n: { $sum: 1 },
      min_bikes: { $min: '$num_bikes_available' },
      max_bikes: { $max: '$num_bikes_available' },
      sum_bikes: { $sum: '$num_bikes_available' },
      measures: { $push: { t: '$polled_at', bikes: '$num_bikes_available', docks: '$num_docks_available' } } } },
  { $out: 'status_hourly' },
]);
show('4.2 a) bucket documents', db.status_hourly.countDocuments());
show('4.2 b) one bucket (3 measures shown)', db.status_hourly.findOne(
  { '_id.station_id': SID, '_id.hour': ISODate('2026-11-17T07:00:00Z') },
  { n: 1, min_bikes: 1, max_bikes: 1, measures: { $slice: 3 } }));
```

`unit: 'hour'`, `min_bikes: { $min: '$num_bikes_available' }`, `max_bikes: { $max: '$num_bikes_available' }` → 9 600 buckets (200 stations × 48 hours). Station 1055541632 at 07:00Z on Tuesday: `n: 12`, min 0, max 6, `sum_bikes: 15`. The `$sort` before the `$group` keeps the `measures` array in time order.
</details>

<details><summary>Step 4.3: native time-series collection</summary>

```js
db.status_ts.drop();
db.createCollection('status_ts', {
  timeseries: { timeField: 'polled_at', metaField: 'meta', granularity: 'minutes' } });
db.status.aggregate([
  { $project: { _id: 0, polled_at: 1, meta: { station_id: '$station_id' },
                bikes: '$num_bikes_available', docks: '$num_docks_available' } },
  // $out into a time-series collection needs the same timeseries options ($merge into one is not allowed)
  { $out: { db: 'velib', coll: 'status_ts',
            timeseries: { timeField: 'polled_at', metaField: 'meta', granularity: 'minutes' } } },
]);
show('4.3 a) time-series measurements', db.status_ts.countDocuments());
show('4.3 b) is it a time-series collection?', db.getCollectionInfos({ name: 'status_ts' })[0].type);
```

111 600 measurements (after the dedup of 3.4). `$merge` into a time-series collection is refused (read the error): only `$out` (which replaces the whole collection) and normal inserts can fill it.
</details>

<details><summary>Step 4.4 and Q4.4: three designs, one answer</summary>

```js
const from = ISODate('2026-11-17T06:00:00Z'), to = ISODate('2026-11-17T09:00:00Z');
const r = (x) => Math.round(x * 10) / 10;
const flat = db.status.aggregate([
  { $match: { station_id: SID, polled_at: { $gte: from, $lt: to } } },
  { $group: { _id: { $dateTrunc: { date: '$polled_at', unit: 'hour' } }, avg: { $avg: '$num_bikes_available' } } },
  { $sort: { _id: 1 } }]).toArray().map((d) => r(d.avg));
const bucket = db.status_hourly.find({ '_id.station_id': SID, '_id.hour': { $gte: from, $lt: to } })
  .sort({ '_id.hour': 1 }).toArray().map((d) => r(d.sum_bikes / d.n));
const ts = db.status_ts.aggregate([
  { $match: { 'meta.station_id': SID, polled_at: { $gte: from, $lt: to } } },
  { $group: { _id: { $dateTrunc: { date: '$polled_at', unit: 'hour' } }, avg: { $avg: '$bikes' } } },
  { $sort: { _id: 1 } }]).toArray().map((d) => r(d.avg));
show('4.4 same answer from the three designs (07h, 08h, 09h Paris)', { flat, bucket, ts });
```

The three designs give 14.3 (07:00), 1.3 (08:00) and 0 (09:00). On `status`: `$match` station + range, `$group` by `$dateTrunc` hour, `$avg`. On `status_hourly`: `$match` the 3 buckets, `$project: { avg: { $divide: ['$sum_bikes', '$n'] } }`, no `$group`. On `status_ts`: same pipeline as on `status`, with `meta.station_id`.
Storage (one reference run): `status` ≈ 7 200 KB on disk, `status_hourly` ≈ 1 500 KB, `status_ts` ≈ 90 KB: the time-series collection groups the measures per station and time span and compresses them column by column.
**Q4.4 c)** A measure is no longer a document: **updating or deleting one measurement** means rewriting an array element inside a bucket (bucket pattern) or is restricted (time-series collections only allow limited updates and deletes), and you **cannot put a unique index** on (station, poll time) of one measure, so the contract of 3.4 is gone. You also pay at write time (the bucket must be found and extended) and the pre-computed `min`/`max`/`sum` must be kept in sync by the application.
</details>

<details><summary>Step 4.5 and Q4.5: schema validation</summary>

```js
db.createCollection('status_checked', { validator: { $jsonSchema: {
  bsonType: 'object', required: ['station_id', 'polled_at', 'num_bikes_available', 'num_docks_available'],
  properties: { station_id: { bsonType: 'long' }, polled_at: { bsonType: 'date' },
                num_bikes_available: { bsonType: 'int', minimum: 0 }, num_docks_available: { bsonType: 'int', minimum: 0 } } } } })
```
The good document is accepted; −1 bikes, `'3'` (string) and the missing `num_docks_available` fail with **121** (`DocumentValidationFailure`, the error lists which rule failed). ★ `db.status.countDocuments({ $jsonSchema: <same schema> })` = 111 582 pass, **18** would be rejected: the 18 (station, poll) observations with a negative bike count (20 documents before the dedup of 3.4, as in 2.3b). "Schemaless" is the default, not the rule: put a contract on the collections other teams read.
</details>

## Part 5: transactions, replica set, change streams

<details><summary>Step 5.1 and Q5.1: a transaction</summary>

```js
db.live.drop(); db.trips.drop();
db.status.aggregate([
  { $match: { polled_at: ISODate('2026-11-17T07:00:20Z') } },
  { $project: { _id: '$station_id', bikes: '$num_bikes_available', docks: '$num_docks_available' } },
  { $out: 'live' },
]);
db.createCollection('trips');                     // create collections BEFORE the transaction (simpler, portable)
const A = Long('1055541632');                     // Place Tony de Graaff
const B = db.live.findOne({ bikes: 0, docks: { $gt: 0 } }, { _id: 1 }, { sort: { _id: 1 } })._id;   // an empty station
show('5.1 before', { A: db.live.findOne({ _id: A }), B: db.live.findOne({ _id: B }), trips: db.trips.countDocuments() });

function rent(stationId, user) {
  const session = db.getMongo().startSession();
  try {
    session.withTransaction(() => {
      const live = session.getDatabase('velib').live;
      const trips = session.getDatabase('velib').trips;
      const res = live.updateOne({ _id: stationId, bikes: { $gt: 0 } }, { $inc: { bikes: -1, docks: 1 } });
      trips.insertOne({ user, from: stationId, started_at: new Date() });
      if (res.modifiedCount === 0) throw new Error(`no bike at station ${stationId}`);   // -> abort: the trip disappears
    }, { readConcern: { level: 'snapshot' }, writeConcern: { w: 'majority' } });
    return 'committed';
  } catch (e) {
    return 'aborted: ' + e.message;
  } finally {
    session.endSession();
  }
}
show('5.2 a) rent at A (has bikes)', rent(A, 'alice'));
show('5.2 b) rent at B (empty)', rent(B, 'bob'));
show('5.2 c) after', { A: db.live.findOne({ _id: A }), B: db.live.findOne({ _id: B }),
                       trips: db.trips.find({}, { _id: 0, user: 1 }).toArray() });
```

`{ $inc: { bikes: -1, docks: 1 } }`. Station 1055541632 goes from 6 bikes / 35 docks to 5 / 36: **committed**; the empty station: **aborted: no bike at …**; `trips` holds **one** trip.
**Q5.1 b)** The trip of the aborted rental was inserted **inside** the transaction: the abort rolls back **every** write of the transaction, so it is nowhere (other sessions never saw it, snapshot isolation). That is the whole point: all or nothing across `live` and `trips`. Note the order trick: the check after the insert is fine because nothing is visible before the commit.
</details>

<details><summary>Step 5.2 and Q5.2: write concern</summary>

```js
const w = db.runCommand({ insert: 'trips', documents: [{ user: 'carol', from: A }], writeConcern: { w: 'majority', j: true } });
show('5.3 a) insert with w: majority, j: true', { ok: w.ok, n: w.n });
let w3;
try {
  db.runCommand({ insert: 'trips', documents: [{ user: 'dave', from: A }], writeConcern: { w: 3, wtimeout: 2000 } });
  w3 = 'no error (the replica set has 3 data-bearing members)';
} catch (e) {
  w3 = `${e.name}: ${e.message}`;
}
show('5.3 b) w: 3 on a ONE-node replica set', w3);
show('5.3 b) but was dave\'s trip written? (a write concern error is NOT a rollback)', db.trips.countDocuments({ user: 'dave' }));
show('5.3 c) default read/write concern of the cluster', (() => {
  const d = db.adminCommand({ getDefaultRWConcern: 1 });
  return { defaultWriteConcern: d.defaultWriteConcern, defaultReadConcern: d.defaultReadConcern };
})());
```

`w: 'majority', j: true` → `{ ok: 1, n: 1 }`. `w: 3` on a one-node replica set → `Not enough data-bearing nodes` … and `countDocuments({ user: 'dave' })` = **1**.
**c)** A write-concern error does **not** mean "not written": the primary applied the write, but it could not confirm the requested durability (3 nodes) in time. The write may survive or, after a failover, be rolled back. The application must treat it as **unknown**: read back or retry with an **idempotent** write (an upsert on a business key, a unique index) so that a retry never creates a duplicate. The default write concern of the cluster is `w: 'majority'`.
</details>

<details><summary>Step 5.3: failover (teacher demo)</summary>

```js
// replica set of 3 members (part5_replica_set.js); shell connected with ?replicaSet=rs0
const velib = db.getSiblingDB('velib');
function waitFor(label, predicate, seconds = 90) {
  for (let i = 0; i < seconds * 2; i++) {
    try { if (predicate()) return true; } catch (e) { /* the shell may be reconnecting during an election */ }
    sleep(500);
  }
  throw new Error(`timeout waiting for: ${label}`);
}
const before = db.hello().primary;
try { db.adminCommand({ replSetStepDown: 20, secondaryCatchUpPeriodSecs: 10 }); } catch (e) { /* connection reset is expected */ }
waitFor('a new primary', () => db.hello().primary && db.hello().primary !== before);
show('3. primary before / after step-down', { before, after: db.hello().primary });
velib.rs_demo.insertOne({ _id: 'after-failover' });    // the shell follows the new primary (replicaSet= in the URI)
show('3. write accepted by the new primary', velib.rs_demo.countDocuments());
```

After `rs.stepDown()`, the members hold an election and a secondary becomes primary within seconds (measure it in the demo: print `rs.status()` in a loop). When a primary **crashes** instead, the others first wait for `electionTimeoutMillis` (10 s by default) without heartbeats before calling the election. During that time **writes fail** (no primary): the drivers retry once (retryable writes) and the shell connected with `?replicaSet=rs0` follows the new primary. Reads with `readPreference: 'secondary'` or `'primaryPreferred'` can still be served. Writes acknowledged only by the old primary (`w: 1`) can be **rolled back**; writes acknowledged with `w: 'majority'` survive.
</details>

<details><summary>Step 5.4 and Q5.4: change streams and Kafka</summary>

```js
db.events.drop(); db.createCollection('events');
const cs = db.events.watch([{ $match: { operationType: { $in: ['insert', 'update'] } } }], { fullDocument: 'updateLookup' });
db.events.insertOne({ _id: 1, station_id: A, kind: 'empty' });
db.events.insertOne({ _id: 2, station_id: B, kind: 'full' });
db.events.updateOne({ _id: 1 }, { $set: { kind: 'refilled' } });
db.events.deleteOne({ _id: 2 });                                         // filtered out by the $match
const seen = [];
let first = null;
for (let i = 0; i < 50 && seen.length < 3; i++) {
  const ev = cs.tryNext();
  if (ev) { seen.push({ op: ev.operationType, id: ev.documentKey._id, kind: ev.fullDocument && ev.fullDocument.kind }); if (!first) first = ev._id; }
  else sleep(100);
}
cs.close();
show('5.4 a) events received', seen);
// Resume after the FIRST event: the consumer missed some events while it was down; it gets them again
const cs2 = db.events.watch([{ $match: { operationType: { $in: ['insert', 'update'] } } }], { resumeAfter: first });
const replay = [];
for (let i = 0; i < 50 && replay.length < 2; i++) {
  const ev = cs2.tryNext();
  if (ev) replay.push({ op: ev.operationType, id: ev.documentKey._id }); else sleep(100);
}
cs2.close();
show('5.4 b) resumed after the first event (like a Kafka consumer offset)', replay);
show('5.4 c) the resume token is an opaque document', Object.keys(first));
```

The listener prints 3 events: insert 1 (`empty`), insert 2 (`full`), update 1 (with `fullDocument: 'updateLookup'`, the document after the update: `refilled`); the delete is filtered out by the `$match`. Restarted with `resumeAfter: <token of the first event>`, it replays the **2** following events. The `events` collection ends with one document `{ _id: 1, kind: 'refilled' }`.
**Q5.4 a)** resume token ↔ **consumer offset** (where I am in the log); oplog window ↔ **topic retention** (how far back I can resume: the oplog is a capped collection, an old token fails once its entry is overwritten); `watch()` filter ↔ **consumer-side filtering** (or one topic per event type). Kafka can keep **weeks of history** independently of the database, serve **many independent consumer groups** at their own pace, accept **producers other than MongoDB** and scale with partitions; a change stream only tells what happened to this database, within the oplog window. A MongoDB **source connector** (Kafka Connect) reads change streams and writes them to Kafka topics: the two are complementary.
</details>

## Contrast box and exit ticket

<details><summary>Contrast box: PostgreSQL JSONB</summary>

```bash
docker compose --profile pg up -d --wait
docker compose exec postgres psql -U postgres -d velib
```

```sql
WITH dedup AS (
  SELECT DISTINCT ON (station_id, polled_at) station_id, polled_at, num_bikes_available AS bikes
  FROM status WHERE is_renting
  ORDER BY station_id, polled_at
), w AS (
  SELECT station_id, bikes, lag(bikes) OVER (PARTITION BY station_id ORDER BY polled_at) AS prev
  FROM dedup
)
SELECT s.name AS station, count(*) AS became_empty
FROM w JOIN stations s USING (station_id)
WHERE bikes = 0 AND prev > 0
GROUP BY s.name
ORDER BY became_empty DESC, station
LIMIT 5;
```

The SQL query gives the same top 5 (26, 25, 20, 19, 18): `DISTINCT ON` = the dedup, `lag()` = `$shift`, the `status` view = `jsonb_array_elements` over the raw file. The choice is driven by the access patterns (table of the box), not by "NoSQL is faster".
</details>

<details><summary>Exit ticket: what a good answer looks like</summary>
<!-- answer: written -->

1. "One station's day: 114 000 documents examined → 278 with `{station_id: 1, polled_at: 1}`" (or the ESR table of 3.2).
2. **Embed** the last 3 reports in the station document (small, bounded, always shown with the station; keep the full history in `reports` and copy the last 3: the "subset pattern").
3. PostgreSQL JSONB when the core data is relational (trips, users, payments with foreign keys and multi-table transactions) and only some attributes are flexible, or when the team already runs PostgreSQL.
</details>

<details><summary>Go further ★: shard key</summary>
<!-- answer: written -->

`polled_at` alone (range) sends **every new write to the last chunk**: one hot shard, the others idle. `station_id` hashed spreads the writes but scatters a time-range query across all shards. A good compromise: compound `{ station_id: 1, polled_at: 1 }` (writes spread by station, one station's history on one shard, time ranges per station served by one shard), or `{ station_id: 'hashed', polled_at: 1 }` for even distribution. The question is the same as in Part 4: which queries, which growth.
</details>
