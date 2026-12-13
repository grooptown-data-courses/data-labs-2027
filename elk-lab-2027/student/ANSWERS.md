# ELK lab: answers (open only after you tried)

One answer per question of `LAB.md`, with the same ids (`1.1` … `Q1` … `W` … `6.4`). Click a line to open it.
**Try first**: write your guess, run the request, run `python student/check.py N`; then compare. You learn much more
from a wrong guess you correct than from reading the answer first. Nothing in this lab is graded.

The numbers come from the reference run on Elasticsearch 9.5.7 with the lab dataset. Percentiles are estimates:
the last digit can change from one run to another.

## Episode 1: analysis and mapping

<details><summary>1.1: tokens of the standard, english and french analyzers</summary>

```text
POST _analyze
{ "analyzer": "standard", "text": "The 2 quick foxes are jumping" }

POST _analyze
{ "analyzer": "english", "text": "The 2 quick foxes are jumping" }

POST _analyze
{ "analyzer": "french", "text": "Les vélos électriques de la station République" }
```
- `standard` → `[the, 2, quick, foxes, are, jumping]`: it **splits** on word boundaries and **lower-cases**. Nothing else:
  no stemming (`foxes` stays `foxes`), no stop words (`the`, `are` stay).
- `english` → `[2, quick, fox, jump]`: it also removes English **stop words** (`the`, `are`) and **stems** (`foxes` → `fox`,
  `jumping` → `jump`).
- `french` on `"Les vélos électriques de la station République"` → `[vélo, elect, station, republ]`: French stop words
  (`les`, `de`, `la`) are removed and the words are stemmed (`vélos` → `vélo`, `électriques` → `elect`,
  `République` → `republ`).

Stemming is a choice you make in the mapping (a language analyzer or a `stemmer` filter), never a default.
</details>

<details><summary>1.2: are <code>republique</code> and <code>république</code> the same token? What did elision and asciifolding do?</summary>

```text
POST _analyze
{ "analyzer": "standard", "text": "Richard Lenoir - Republique / Molière - République" }

POST _analyze
{ "tokenizer": "standard", "filter": ["elision", "lowercase", "asciifolding"],
  "text": "Gare de l'Est - Molière - République" }
```
- With `standard`: `[richard, lenoir, republique, molière, république]`. **No**: `republique` and `république` are two
  different tokens, so a search typed without the accent misses the names written with it (and the other way round).
  The Vélib' feed contains both spellings.
- The custom chain gives `[gare, de, est, moliere, republique]`:
  - `elision` removed the French article glued with an apostrophe: `l'Est` → `Est`;
  - `lowercase` lower-cased;
  - `asciifolding` replaced accented letters by their ASCII form: `Molière` → `moliere`, `République` → `republique`.
- Note that `de` is still there: no stop-word filter in this chain (we only want to fold, not to remove words).
</details>

<details><summary>1.3: the mapping of <code>velib-stations</code></summary>

```text
PUT velib-stations
{
  "settings": {
    "number_of_shards": 1, "number_of_replicas": 0,
    "analysis": {
      "filter":   { "fr_elision": { "type": "elision", "articles_case": true,
                                    "articles": ["l","d","j","m","n","s","t","c","qu"] } },
      "analyzer": { "name_folded": { "type": "custom", "tokenizer": "standard",
                                     "filter": ["fr_elision", "lowercase", "asciifolding"] } }
    }
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "station_id":     { "type": "keyword" },
      "station_code":   { "type": "keyword" },
      "name": { "type": "text", "analyzer": "name_folded",
                "fields": { "std":     { "type": "text", "analyzer": "standard" },
                            "keyword": { "type": "keyword" } } },
      "location":       { "type": "geo_point" },
      "capacity":       { "type": "integer" },
      "rental_methods": { "type": "keyword" }
    }
  }
}
```
Why:
- **0 replicas**: a replica is never put on the same node as its primary; with one node it stays unassigned and the
  index is *yellow*.
- **Multi-fields**: the same value of `name` is indexed three times, in three ways: folded words for search (`name`),
  plain standard words to compare (`name.std`), and the whole string as one term (`name.keyword`) for sorting, exact
  match and aggregations. You send `name` once; Elasticsearch fills the sub-fields.
- `articles_case: true` makes the elision filter match `L'` and `l'` alike.
- The analyzer is set at **index** time and used again at **query** time on the same field: both sides are folded the
  same way. Settings and analyzers cannot be changed on an index that has data without closing or reindexing it:
  hence "DELETE, fix, PUT again, reload" when you make a mistake.

`python student/check.py 1` checks the settings, runs `name_folded` on a test name and reads the mapping.
</details>

<details><summary>1.4: <code>name</code> vs <code>name.std</code> on "Gare de l'Est - Faubourg-Saint-Martin": what differs, and why?</summary>

```text
POST velib-stations/_analyze
{ "field": "name", "text": "Gare de l'Est - Faubourg-Saint-Martin" }

POST velib-stations/_analyze
{ "field": "name.std", "text": "Gare de l'Est - Faubourg-Saint-Martin" }
```
- `name` (name_folded) → `[gare, de, est, faubourg, saint, martin]`
- `name.std` (standard) → `[gare, de, l'est, faubourg, saint, martin]`

The only difference is **`est` vs `l'est`**. The standard tokenizer follows the Unicode word-boundary rules, where an
apostrophe *between two letters* belongs to the word: `l'est` stays one token. The **`fr_elision` filter** of
`name_folded` then strips the article `l'`. Consequence: a search for `est` (or `Est`) finds "Gare de l'Est" on `name`
but **not** on `name.std`. The hyphens split words in both analyzers (`faubourg`, `saint`, `martin`).
</details>

<details><summary>1.5: loading the stations</summary>

```bash
python student/load_data.py stations
```
```text
GET velib-stations/_count
```
`python student/load_data.py stations` sends the 1 526 stations of the catalogue with the **bulk API** (official Python
client, `helpers.streaming_bulk`): `1526 sent -> {201: 1526}`, and `GET velib-stations/_count` → `1526`.
Each document gets `_id` = its `station_id`, so loading twice overwrites the same 1 526 documents instead of
duplicating them (status 200 instead of 201 on the second run).
The loader refuses to run before the `PUT velib-stations` of 1.3: a load into a missing index would let Elasticsearch
create it with guessed types (`station_id` as `text` + `.keyword`), and your `PUT` would then fail with
`resource_already_exists_exception`. If that happened anyway: `DELETE velib-stations`, run the 1.3 `PUT`, load again.
</details>

<details><summary>1.6: why is the test document refused?</summary>

```text
POST velib-stations/_doc
{ "station_id": "x", "name": "Test", "colour": "green" }
```
HTTP 400 `strict_dynamic_mapping_exception`: *mapping set to strict, dynamic introduction of [colour] within [_doc] is
not allowed*. The mapping says `"dynamic": "strict"`, and `colour` is not in it. The **whole document** is refused (not
just the field): `_count` stays at 1 526.

Without `strict` (the default is `"dynamic": true`), Elasticsearch would silently **add** a field `colour` to the mapping
(as `text` + `colour.keyword`): one typo in a producer and the mapping grows a wrong field for ever (a field cannot be
removed from a mapping without reindexing). `"dynamic": false` is the middle way: the unknown field stays in `_source`
but is not indexed, so it is not searchable.
</details>

<details><summary>Q1: why is <code>station_id</code> a <code>keyword</code> and not an <code>integer</code>?</summary>
<!-- answer: written -->

Any two of these:
1. **It is an identifier, not a quantity**: you never add, average or compare ranges of ids. `keyword` is made for exact
   match (`term`), `terms` aggregations and sorting; numeric fields are optimised for **range** queries (a BKD tree),
   and exact lookups on them are slower.
2. **It does not fit**: the catalogue has `station_id` values such as `19179944124`, larger than the maximum of an
   `integer` (2 147 483 647). Even `long` would only hide the real point.
3. **The source says it is a string**: in the GBFS standard `station_id` is a string; an id can carry letters or
   leading zeros one day (`station_code` `"09020"` would lose its zero as a number).
4. Joins and lookups (the enrich policy of Episode 3, the ES|QL `LOOKUP JOIN` of 4.5c) match on the **same type** on both
   sides: keep ids as `keyword` everywhere.
</details>

## Episode 2: Query DSL

<details><summary>2.1: "republique" on <code>name.std</code> (2.1a) and on <code>name</code> (2.1b): how many hits, why?</summary>

```text
### 2.1a  match "republique" on name.std
GET velib-stations/_search
{ "query": { "match": { "name.std": "republique" } }, "size": 20 }

### 2.1b  match "republique" on name
GET velib-stations/_search
{ "query": { "match": { "name": "republique" } }, "size": 20 }
```
- **2.1a: 2 hits** on `name.std` (Richard Lenoir - Republique, Faubourg Du Temple - Republique): the standard analyzer keeps
  the accent, so only the names *written without* an accent contain the token `republique`.
- **2.1b: 23 hits** on `name`: `name_folded` folded every `république` to `republique` at index time, and folds the
  query the same way: both spellings match.

The query is analysed with the analyzer **of the field you search**: choose the field, you choose the matching rules.
</details>

<details><summary>2.2: URI search vs Query DSL</summary>

```text
GET velib-stations/_search?q=name:gare

GET velib-stations/_search
{ "query": { "match": { "name": "gare" } } }
```
Same total both ways: **65** stations. `?q=name:gare` is the *Lucene query-string* syntax in the URL: handy in a
terminal, but special characters must be escaped, a user's input can break the syntax (HTTP 400), and you cannot
compose it with filters, aggregations or highlighting. The JSON Query DSL is composable and is what you write in code.
</details>

<details><summary>2.3: <code>must</code> vs <code>filter</code>: score and cache</summary>

```text
GET velib-stations/_search
{
  "query": { "bool": {
    "must":   [ { "match": { "name": "gare" } } ],
    "filter": [ { "range": { "capacity": { "gte": 40 } } } ]
  } },
  "sort": [ { "capacity": "desc" }, { "name.keyword": "asc" } ],
  "size": 5
}
```
**24 hits**; first `Gare d'Austerlitz - Pont Charles de Gaulle`.
- **Score**: a clause in `must` takes part in the relevance score (BM25); a clause in `filter` is a yes/no condition
  that adds **nothing** to the score.
- **Cache**: filter clauses can be cached by Elasticsearch (a bitset of matching documents per segment, reused by the
  next query with the same filter) and skip scoring: cheaper. Rule: what the user *typed* goes in `must` (or `should`),
  what is a *condition* (numbers, dates, ids, statuses) goes in `filter`.
- Here we also **sort** by capacity: the score is not used to order the hits at all (`_score` is `null` in the hits).
</details>

<details><summary>2.4: <code>term</code> on <code>name</code> (0) vs on <code>name.keyword</code> (1): why?</summary>

```text
### 2.4a  term on name
GET velib-stations/_search
{ "query": { "term": { "name": "Gare du Nord - La Chapelle" } } }

### 2.4b  term on name.keyword
GET velib-stations/_search
{ "query": { "term": { "name.keyword": "Gare du Nord - La Chapelle" } } }
```
- **2.4a: 0 hits.** `term` does **not** analyse its input: it looks for the exact token `Gare du Nord - La Chapelle` in
  the index of `name`. But `name` was analysed at index time into `gare`, `du`, `nord`, `la`, `chapelle`: no token
  equals the whole string.
- **2.4b: 1 hit.** `name.keyword` indexed the whole value as **one** token, so the exact string matches.

Rule: `term` / `terms` on `keyword` fields (ids, codes, statuses, exact names); `match` on `text` fields.
</details>

<details><summary>2.5: the 5 stations nearest to Notre-Dame within 500 m</summary>

```text
GET velib-stations/_search
{
  "query": { "bool": { "filter": [
    { "geo_distance": { "distance": "500m", "location": { "lat": 48.8530, "lon": 2.3499 } } } ] } },
  "sort": [ { "_geo_distance": { "location": { "lat": 48.8530, "lon": 2.3499 }, "order": "asc", "unit": "m" } } ],
  "size": 5
}
```
`hits.total` = **13** stations within 500 m; 5 are returned; the first is `Arcole - Notre-Dame`, its `sort` value is
the distance: **≈ 105 m**. The distance is a yes/no condition, so it sits in `filter` (no score); the order comes from
the `_geo_distance` sort, which also gives the distance back in each hit's `sort` array. This only works because
`location` is mapped as `geo_point` (with a `text` or `float` mapping, the query fails).
</details>

<details><summary>2.6: the three ingredients of BM25 in <code>_explain</code></summary>

```text
GET velib-stations/_explain/1063984816
{ "query": { "match": { "name": "gare nord" } } }
```
`"matched": true`, score **≈ 7.15** = sum of one weight per query term: `gare` ≈ 2.62 + `nord` ≈ 4.54. Each weight is
`boost × idf × tf`:
- **IDF** (inverse document frequency) = `log(1 + (N - n + 0.5) / (n + 0.5))`: `gare` is in n = 65 of N = 1 526 names
  → 3.15; `nord` is in only 6 → **5.46**. The rarer word weighs more.
- **TF** (term frequency) = `freq / (freq + k1 × (1 - b + b × dl / avgdl))`: each word appears once (`freq` = 1), with
  `k1` = 1.2 (saturation: the 10th occurrence adds little) and `b` = 0.75.
- **Field length**: `dl` = 5 tokens for this name vs `avgdl` ≈ 3.34 on average: a longer-than-average name gets a lower
  TF. A match in a short field counts more than the same match in a long one.

(The `boost` 2.2 is `k1 + 1`, a constant of Lucene's BM25 formula.)
</details>

<details><summary>Q2: paging through all the stations</summary>

`search_after`: sort on a field that is **unique** (e.g. `station_id`, or `_shard_doc` with a point in time), read the
`sort` values of the **last** hit, and pass them in the next request:
```text
GET velib-stations/_search
{ "query": { "match_all": {} }, "sort": [ { "station_id": "asc" } ], "size": 500 }

GET velib-stations/_search
{ "query": { "match_all": {} }, "sort": [ { "station_id": "asc" } ], "size": 500,
  "search_after": ["2002864789"] }
```
The first page ends with the hit whose `sort` is `["2002864789"]` (measured on the lab data); the second request
starts right after it (first hit `20033972555`). Repeat with the last `sort` of each page: 500 + 500 + 500 + 26 =
1 526 stations, then an empty page tells you to stop.
For a consistent view while documents change, open a **point in time** first (`POST velib-stations/_pit?keep_alive=1m`)
and pass its id in each request. `from + size` beyond 10 000 is refused (`index.max_result_window`) because every
shard would have to collect and sort `from + size` hits; `scroll` is no longer recommended for deep paging.
Note: `station_id` is a `keyword`, so it sorts as **text** (`"100227241"` comes after `"1002059045"`): fine for paging,
not for display.
</details>

## Episode 3: ingest pipeline, enrich, data stream, ILM

<details><summary>3.1: the reference index</summary>

```text
PUT velib-station-ref
{
  "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
  "mappings": { "dynamic": "strict", "properties": {
    "station_id":     { "type": "keyword" },
    "station_code":   { "type": "keyword" },
    "name":           { "type": "text", "fields": { "keyword": { "type": "keyword" } } },
    "location":       { "type": "geo_point" },
    "capacity":       { "type": "integer" },
    "rental_methods": { "type": "keyword" } } }
}
```
then `python student/load_data.py station-ref` → 198 documents: the station file delivered **with** the replay, so it
describes the network as it was on 16–17 Nov.
</details>

<details><summary>3.2: the enrich policy</summary>

```text
PUT _enrich/policy/velib-station-ref-policy
{ "match": { "indices": "velib-station-ref", "match_field": "station_id",
             "enrich_fields": ["name", "location", "capacity"] } }

POST _enrich/policy/velib-station-ref-policy/_execute
```
`_execute` copies the reference index into a hidden, read-only, force-merged **enrich index**
(`.enrich-velib-station-ref-policy-<timestamp>`): the `enrich` processor reads that copy, fast, on every document.
This is why the policy must be re-executed when the reference data changes, and why it is immutable (to change it:
delete the pipelines that use it, delete it, create it again).
</details>

<details><summary>3.3: the pipeline <code>velib-status-clean</code> (3.3a, 3.3b, 3.3c), and why this order</summary>

The final pipeline (after 3.3c, bug fixed):
```text
PUT _ingest/pipeline/velib-status-clean
{
  "description": "Velib GBFS station_status record -> clean typed document (ELK lab 2027)",
  "processors": [
    { "date":   { "field": "poll_ts", "formats": ["UNIX"], "target_field": "@timestamp" } },
    { "date":   { "field": "last_reported", "formats": ["UNIX"], "target_field": "last_reported", "ignore_failure": true } },
    { "convert":{ "field": "station_id", "type": "string" } },
    { "rename": { "field": "stationCode", "target_field": "station_code", "ignore_missing": true } },
    { "remove": { "field": ["numBikesAvailable", "numDocksAvailable", "station_opening_hours", "poll_ts"], "ignore_missing": true } },
    { "script": {
        "description": "flatten num_bikes_available_types, GBFS 0/1 integers -> booleans",
        "source": """
          if (ctx.num_bikes_available_types != null) {
            for (def t : ctx.num_bikes_available_types) {
              for (def e : t.entrySet()) { ctx['bikes_' + e.getKey()] = e.getValue(); }
            }
            ctx.remove('num_bikes_available_types');
          }
          for (String f : ['is_installed', 'is_renting', 'is_returning']) {
            if (ctx[f] != null) { ctx[f] = ctx[f] == 1; }
          }
        """
    } },
    { "enrich": { "policy_name": "velib-station-ref-policy", "field": "station_id", "target_field": "station", "ignore_missing": true } },
    { "script": {
        "description": "data quality flags + fill rate",
        "source": """
          List q = new ArrayList();
          int b = ctx.num_bikes_available;
          int d = ctx.num_docks_available;
          if (b < 0) { q.add('negative_value'); }
          if (ctx.station == null) { q.add('unknown_station'); }
          else if (b > ctx.station.capacity) { q.add('over_capacity'); }
          if (b >= 0 && b + d > 0) { ctx.fill_rate = (double) b / (b + d); }
          ctx.quality_flags = q;
          ctx.is_valid = q.isEmpty();
        """
    } }
  ],
  "on_failure": [
    { "set": { "field": "error.message", "value": "{{ _ingest.on_failure_message }}" } }
  ]
}
```
What you wrote, step by step:
- **3.3a**: `{ "date": { "field": "poll_ts", "formats": ["UNIX"], "target_field": "@timestamp" } }` and
  `{ "convert": { "field": "station_id", "type": "string" } }`. The `_simulate` then shows `@timestamp`
  `2026-11-16T07:00:15.000Z`, `station_id` `"1063984816"` (a string), `station_code` `"10041"`, `bikes_mechanical` 3,
  `bikes_ebike` 2, `is_renting` `true`.
- **3.3b**: `{ "enrich": { "policy_name": "velib-station-ref-policy", "field": "station_id", "target_field": "station",
  "ignore_missing": true } }`. The `_simulate` shows `station.name` `Gare du Nord - La Chapelle`, `station.capacity` 18.
- **3.3c**: the bug was `ctx.fill_rate = b / (b + d);`. In Painless (as in Java) `int / int` is an **integer** division:
  5 / 17 = 0. The fix casts one side first: `(double) b / (b + d)` → 0.294. (`(double) (b / (b + d))` would still give
  0.0: the cast must come before the division.)

Why this order:
- `convert` turns the numeric `station_id` into a string **before** `enrich`, whose match field is a `keyword`: with a
  number, no station is found.
- The quality script runs **after** `enrich` because it reads `ctx.station.capacity` and tests `ctx.station == null`:
  before `enrich`, every record would be flagged `unknown_station`.
- `date` reads `poll_ts` before `remove` deletes it: a processor sees the document as the previous ones left it.

Also:
- `over_capacity` is an `else if`: without the reference station, the capacity is unknown.
- `on_failure` at pipeline level: a document whose processing fails is still indexed, with `error.message`, instead of
  being lost (you can then search for `error.message: *`). In `_simulate`, the same `error.message` names the processor
  that failed: your first debugging tool.
</details>

<details><summary>3.4: the full test with <code>_simulate</code> before loading</summary>

```text
POST _ingest/pipeline/velib-status-clean/_simulate
{
  "docs": [
    { "_source": { "station_id": 1063984816, "num_bikes_available": 5, "numBikesAvailable": 5,
        "num_bikes_available_types": [ { "mechanical": 3 }, { "ebike": 2 } ],
        "num_docks_available": 12, "numDocksAvailable": 12, "is_installed": 1, "is_returning": 1, "is_renting": 1,
        "last_reported": 1794812322, "stationCode": "10041", "station_opening_hours": null,
        "poll_ts": 1794812415, "poll_file": "station_status_20261116T080000.json" } },
    { "_source": { "station_id": 102343591, "num_bikes_available": -1,
        "num_bikes_available_types": [ { "mechanical": 0 }, { "ebike": 0 } ],
        "num_docks_available": 20, "is_installed": 1, "is_returning": 1, "is_renting": 0,
        "last_reported": 1794812322, "poll_ts": 1794812415, "poll_file": "demo.json" } }
  ]
}
```
Doc 1 (station 1063984816): `@timestamp` 2026-11-16T07:00:15Z, `bikes_mechanical` 3, `bikes_ebike` 2, `is_renting`
`true`, `station.name` `Gare du Nord - La Chapelle`, `fill_rate` = 5 / 17 ≈ **0.294**, `quality_flags` `[]`,
`is_valid` `true`; `poll_ts`, `numBikesAvailable`, `stationCode` are gone.
Doc 2 (station 102343591): `quality_flags` **`["negative_value", "unknown_station"]`**, no `fill_rate` (negative bikes),
`is_valid` `false`. `_simulate` writes nothing: test every pipeline change this way before loading 114 000 documents.
`python student/check.py 3` runs the same two records through **your** pipeline (3.3a, 3.3b, 3.3c).
</details>

<details><summary>3.5: the ILM policy, and from when are the 90 days counted?</summary>

```text
PUT _ilm/policy/velib-status-ilm
{ "policy": { "phases": {
    "hot":    { "actions": { "rollover": { "max_age": "7d", "max_primary_shard_size": "10gb" } } },
    "delete": { "min_age": "90d", "actions": { "delete": {} } } } } }
```
The `min_age` of a phase counts from the **rollover** of the backing index (its *lifecycle date*; for an index that never
rolled over, from its creation), **not** from the `@timestamp` of the documents. A backing index is written for up to
7 days, then rolled over, then deleted 90 days later: a document lives between 90 and 97 days. And our replay of
16–17 Nov, loaded today, will be deleted about 90 days after **today**: `GET .ds-velib-status-*/_ilm/explain` shows
`lifecycle_date_millis` = the load time. (To date an index from its data, set `index.lifecycle.origination_date`.)
</details>

<details><summary>3.6: the index template</summary>

```text
PUT _index_template/velib-status
{
  "index_patterns": ["velib-status*"],
  "data_stream": {},
  "priority": 500,
  "template": {
    "settings": { "number_of_shards": 1, "number_of_replicas": 0,
                  "index.lifecycle.name": "velib-status-ilm",
                  "index.default_pipeline": "velib-status-clean" },
    "mappings": { "dynamic": "strict", "properties": {
      "@timestamp": { "type": "date" }, "last_reported": { "type": "date" },
      "station_id": { "type": "keyword" }, "station_code": { "type": "keyword" },
      "num_bikes_available": { "type": "integer" }, "num_docks_available": { "type": "integer" },
      "bikes_mechanical": { "type": "integer" }, "bikes_ebike": { "type": "integer" },
      "is_installed": { "type": "boolean" }, "is_renting": { "type": "boolean" }, "is_returning": { "type": "boolean" },
      "fill_rate": { "type": "float" }, "quality_flags": { "type": "keyword" }, "is_valid": { "type": "boolean" },
      "poll_file": { "type": "keyword" },
      "station": { "properties": { "station_id": { "type": "keyword" },
        "name": { "type": "text", "fields": { "keyword": { "type": "keyword" } } },
        "location": { "type": "geo_point" }, "capacity": { "type": "integer" } } },
      "error": { "properties": { "message": { "type": "text" } } } } }
  }
}
```
- `"data_stream": {}`: the first document sent to `velib-status` creates a **data stream**, not an index.
- `index.default_pipeline`: every write gets the cleaning, whoever the producer is (this script, Kafka Connect,
  Airflow…), without passing `?pipeline=`.
- `priority` 500: higher than Elasticsearch's built-in templates, so ours wins for `velib-status*`.
- The strict mapping describes the **cleaned** document: a field the pipeline forgot to rename or remove makes the load
  fail loudly.
</details>

<details><summary>3.7: what happens when you load a second time?</summary>

```bash
python student/load_data.py status        # first load
python student/load_data.py status        # second load
```
```text
GET _data_stream/velib-status

GET velib-status/_count

GET .ds-velib-status-*/_ilm/explain

GET velib-status/_search
{ "size": 1, "query": { "term": { "station_id": "1063984816" } }, "sort": [ { "@timestamp": "asc" } ] }
```
First run: `created (201): 111600  duplicates refused (409): 2400`, `count in velib-status = 111600`.
**Second run: `created (201): 0  duplicates refused (409): 114000`, the count stays 111 600.** Every document has a
deterministic id `<station_id>-<poll_ts>` and is sent with `op_type: create`: a document that exists is refused
(409), never counted twice. Loading is **idempotent**: you can re-run a failed load safely.
Then: `GET _data_stream/velib-status` shows one backing index `.ds-velib-status-<date>-000001` (generation 1), the
template and the ILM policy; `_ilm/explain` shows phase `hot` (waiting for the 7 days / 10 GB rollover); one document of
station 1063984816 shows the cleaned, enriched shape of 3.4.

**The two traps of this step, and the way out:**
- *Pipeline fixed after the load.* The stored documents went through the old pipeline and never go through it again;
  a second load is refused as duplicates (409), so nothing changes. Way out:
  ```text
  DELETE _data_stream/velib-status
  ```
  (the template, the pipeline and the policies stay), check 3.3 again, then `python student/load_data.py status`.
- *Load run before the 3.6 template.* Elasticsearch created a **plain index** `velib-status` with a dynamic mapping
  (guessed types) and no pipeline; the checker says "velib-status is a plain index, not a data stream". Way out:
  ```text
  DELETE velib-status
  ```
  then load again. The loader refuses to start when the template is missing, has no `data_stream` or
  no `index.default_pipeline`, or when `velib-status` is a plain index.
</details>

<details><summary>Q3: data stream vs plain index</summary>
<!-- answer: written -->

Two of:
- **Append-only**: writes must be `op_type: create`; you cannot overwrite or update a document by `_id` through the
  stream (only `_update_by_query` / `_delete_by_query`, or on the backing index itself).
- **One write index**: every write goes to the current backing index; reads cover all backing indices.
- **`@timestamp` is mandatory**: a document without it is refused.
- **Rollover** creates a new backing index (by age or size), and retention deletes **whole backing indices**: cheap, no
  per-document delete.

Right for logs and metrics because they are **immutable events in time order**: you add, you never edit, you query by
time range, and you expire by age. Mutable entities (a customer, a station catalogue) belong in a plain index.
</details>

## Episode 4: aggregations and ES|QL

<details><summary>4.1: records per quality flag and per validity</summary>

```text
GET velib-status/_search
{ "size": 0,
  "aggs": { "flags": { "terms": { "field": "quality_flags", "size": 10 } },
            "valid": { "terms": { "field": "is_valid" } } } }
```
`unknown_station` **1 116**, `negative_value` **18**, `over_capacity` **14**; valid **110 452** / invalid **1 148**
(= 1 116 + 18 + 14: no record carries two flags in this data). The same numbers as the PySpark lab's `_truth.json`: two
engines, one truth. A `terms` aggregation on a `boolean` field gives buckets `1` / `0` with `key_as_string` `true` / `false`.
</details>

<details><summary>4.2: fill rate per hour in Paris time</summary>

```text
GET velib-status/_search
{ "size": 0,
  "query": { "bool": { "filter": [
    { "term": { "is_valid": true } }, { "term": { "is_renting": true } },
    { "range": { "@timestamp": { "gte": "2026-11-16T00:00:00+01:00", "lt": "2026-11-17T00:00:00+01:00" } } } ] } },
  "aggs": { "per_hour": {
    "date_histogram": { "field": "@timestamp", "calendar_interval": "1h", "time_zone": "Europe/Paris" },
    "aggs": { "avg_fill": { "avg": { "field": "fill_rate" } } } } } }
```
24 buckets: 00:00 → **0.403** … 10:00 → **0.448**. Dates are stored in UTC; `time_zone` makes the buckets start at
Paris hours (and the labels show +01:00). Without it, the bucket called "00:00" is 01:00 in Paris: one hour off.
</details>

<details><summary>4.3: top 5 emptiest stations, and the <code>order</code> trap</summary>

```text
GET velib-status/_search
{ "size": 0,
  "query": { "bool": { "filter": [ { "term": { "is_valid": true } }, { "term": { "is_renting": true } } ] } },
  "aggs": { "by_station": {
    "terms": { "field": "station.name.keyword", "size": 500 },
    "aggs": {
      "empty_polls": { "filter": { "term": { "num_bikes_available": 0 } } },
      "empty_share": { "bucket_script": { "buckets_path": { "e": "empty_polls._count", "n": "_count" },
                                          "script": "params.e / params.n" } },
      "top5": { "bucket_sort": { "sort": [ { "empty_share": { "order": "desc" } } ], "size": 5 } } } } } }
```
Victor Cousin - Cujas **0.229**, Édouard Vaillant - Place Jean Jaurès 0.192, Mairie du 12ème and Mornay - Sully 0.188,
Monte Cristo - Bagnolet 0.186.
**The trap**: `"order": { "empty_share": "desc" }` inside `terms` gives HTTP 400 *Invalid aggregation order path
[empty_share]. Cannot find aggregation named [empty_share]*. `terms` can only order by a metric computed while the
documents are collected; `bucket_script` is a **pipeline** aggregation, computed afterwards on the buckets. So: ask for
**all** the buckets (`size` 500 > 198 stations) and sort them with `bucket_sort`, itself a pipeline aggregation.
(Mairie du 12ème has only 287 polls, not 558: it was not renting half of the time, and those polls are filtered out.)
</details>

<details><summary>4.4: percentiles and cardinality: exact or estimated?</summary>

```text
GET velib-status/_search
{ "size": 0, "query": { "term": { "is_valid": true } },
  "aggs": { "fill_pct": { "percentiles": { "field": "fill_rate", "percents": [5, 50, 95] } },
            "stations": { "cardinality": { "field": "station_id" } } } }
```
≈ **0.003–0.008 / 0.429 / 0.955** and **198** stations. Both are **estimates**: `percentiles` uses a TDigest sketch
(the tails, like the 5th percentile, move a little between runs), `cardinality` uses HyperLogLog++, which is close to
exact below its `precision_threshold` (3 000 by default) and approximate above. They cost little memory whatever the
data size: that is the trade-off.
</details>

<details><summary>4.5a: 4.3 in ES|QL, and why the share is 0 without <code>TO_DOUBLE</code></summary>

```text
POST _query?format=txt
{ "query": """
    FROM velib-status
    | WHERE is_valid AND is_renting
    | EVAL empty = CASE(num_bikes_available == 0, 1, 0)
    | STATS polls = COUNT(*), empty_polls = SUM(empty) BY station.name.keyword
    | EVAL empty_share = ROUND(TO_DOUBLE(empty_polls) / polls, 3)
    | SORT empty_share DESC, station.name.keyword ASC
    | LIMIT 5
""" }
```
Same top 5 as 4.3 (0.229, 0.192, 0.188, 0.188, 0.186). `empty_polls / polls` is **long / long**: ES|QL does an
**integer** division, truncated, and since `empty_polls < polls` the result is 0 for every station (128 / 558 = 0).
`TO_DOUBLE` on one side makes it a floating-point division. Same trap as `int / int` in Painless (3.3) or Java.
</details>

<details><summary>4.5b: the emptiest hour of the day in Paris</summary>

```text
POST _query?format=txt
{ "query": """
    FROM velib-status
    | WHERE is_valid AND is_renting
    | EVAL hour = DATE_EXTRACT("hour_of_day", @timestamp)
    | STATS empty_share = ROUND(AVG(CASE(num_bikes_available == 0, 1.0, 0.0)), 4) BY hour
    | SORT empty_share DESC
    | LIMIT 3
""", "time_zone": "Europe/Paris" }
```
**09:00 (0.1019)**, 10:00 (0.0902), 21:00 (0.0842): the morning commute empties the stations. Without
`"time_zone"` ES|QL works in UTC and answers 8, 9, 20: the right shape, one hour off. `AVG` of a 1.0 / 0.0 column is a
share, computed in one step.
</details>

<details><summary>4.5c: LOOKUP JOIN on the unknown stations</summary>

```text
PUT velib-station-lookup
{ "settings": { "index.mode": "lookup", "number_of_replicas": 0 },
  "mappings": { "properties": { "station_id": { "type": "keyword" }, "name": { "type": "keyword" },
                                "capacity": { "type": "integer" } } } }

POST _reindex?refresh=true
{ "source": { "index": "velib-stations", "_source": ["station_id", "name", "capacity"] },
  "dest":   { "index": "velib-station-lookup" } }

POST _query?format=txt
{ "query": """
    FROM velib-status
    | WHERE "unknown_station" == quality_flags
    | STATS records = COUNT(*) BY station_id
    | LOOKUP JOIN velib-station-lookup ON station_id
    | KEEP station_id, records, name, capacity
""" }
```
2 stations, 558 records each: **Hôtel de ville de Fontenay-sous-Bois** and **Louis Pasteur - Albert Petit**. They
exist in today's catalogue (1 526 stations) but not in the 198-station reference file of the replay: the **reference
was stale**, the records were fine. A `lookup` index has a single shard available on every node, which lets ES|QL join
it at query time; the join key must have the same name and type (`keyword`) on both sides.
</details>

<details><summary>Q4: Query DSL or ES|QL? What can't ES|QL do that the pipeline did?</summary>
<!-- answer: written -->

- **Python job / application**: the Query DSL is the usual choice when you need relevance scoring, highlighting,
  `search_after` paging or precise aggregation control, and its JSON is easy to build and test in code. ES|QL can also
  be called from Python (`es.esql.query`), and for a pure analytics job it is often clearer.
- **Notebook / exploration**: ES|QL. One readable pipe, step by step, with `EVAL` and `STATS`, results as a table.
- **What ES|QL cannot do here**: it **reads** at query time; it does not change what is stored. The ingest pipeline
  wrote the cleaned types, the booleans, the station name, the quality flags and `fill_rate` **into every document
  once**, so every query, dashboard and other tool gets them for free. A query-time join (`LOOKUP JOIN`, `ENRICH`) is
  paid again by each query and is invisible to a Kibana panel built on the raw data.
</details>

## Episode 5: Kibana dashboard

<details><summary>5.1: the data view, Discover, a Lens panel</summary>
<!-- answer: written -->

A **data view** tells Kibana which indices to read (`velib-status`) and which field is the time (`@timestamp`). Discover
shows nothing with the default "Last 15 minutes" because the replay is from 16–17 Nov 2026: pick that range. In Lens,
drag `@timestamp` to the horizontal axis and `fill_rate` to the vertical axis (Lens proposes *Median* or *Average*:
choose Average), then add the filter `is_valid : true` (KQL). Save the dashboard: `python student/check.py 5` looks for
a dashboard or Lens of your own.
</details>

<details><summary>5.2: importing the shipped dashboard</summary>

```bash
python tools/kibana_dashboard.py check
```
`"successCount": 6`: 1 data view + 4 Lens visualizations + 1 dashboard. Saved objects keep their **ids**, so the
import recreates the same objects (with *overwrite*, it replaces them). `python tools/kibana_dashboard.py check` also
verifies that every reference of the dashboard resolves.
</details>

<details><summary>5.3: what links the dashboard to its panels and the panels to the data view?</summary>
<!-- answer: written -->

**References by id.** In the NDJSON, the dashboard's `panelsJSON` names each panel `panelRefName: "panel_0"` …, and its
`references` array maps `panel_0` → `{"type": "lens", "id": "velib-kpi-records"}` …. Each Lens has its own
`references`: `indexpattern-datasource-layer-layer1` → `{"type": "index-pattern", "id": "velib-status-dv"}`.
Ids, not titles: rename a panel and nothing breaks; import into an environment that has another data view id and the
panels are broken unless you import the data view with them (*include related objects*).
</details>

<details><summary>Q5: why ship a dashboard as NDJSON in Git?</summary>
<!-- answer: written -->

- **Reproducible**: dev, test and production get the *same* dashboard, imported by a script or a CI job, not rebuilt by
  hand with small differences (drift).
- **Reviewable and versioned**: a change is a diff in a pull request; you can go back to the previous version.
- **Recoverable**: after a cluster loss, the dashboards come back in one import.
- Limits: the file holds ids and a Kibana version; Kibana migrates older exports when importing, not newer ones.
</details>

<details><summary>W: wrap-up for your project</summary>
<!-- answer: written -->

No single answer: decide for **your** data and justify.
- `text` = what people search with words (titles, descriptions, messages), often with a `.keyword` sub-field;
  `keyword` = everything you filter, group or join on (ids, codes, statuses, tags, categories).
- **Ingest pipeline** = per-document cleaning that every producer needs: types, renames, flags, enrichment from a
  small reference. **Spark / Airflow** = what needs many documents at once or heavy work: joins of large tables,
  deduplication across time, aggregates, re-processing history.
- Three panels = three questions a user asks, each answered by one chart (e.g. "how many valid records today", "how
  does the fill rate move over the day", "which stations are often empty").
</details>

## Episode 6 (stretch): full-text search on tickets

<details><summary>6.1: one text, three analyses</summary>

```text
PUT velib-tickets
{ "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
  "mappings": { "dynamic": "strict", "properties": {
    "ticket_id": { "type": "keyword" }, "created_at": { "type": "date" }, "station_id": { "type": "keyword" },
    "lang": { "type": "keyword" }, "category": { "type": "keyword" },
    "title": { "type": "text", "copy_to": "text",
               "fields": { "en": { "type": "text", "analyzer": "english" }, "fr": { "type": "text", "analyzer": "french" } } },
    "body":  { "type": "text", "copy_to": "text",
               "fields": { "en": { "type": "text", "analyzer": "english" }, "fr": { "type": "text", "analyzer": "french" } } },
    "text":  { "type": "text",
               "fields": { "en": { "type": "text", "analyzer": "english" }, "fr": { "type": "text", "analyzer": "french" } } } } } }
```
`copy_to` indexes title and body into one searchable field `text` (it is **not** added to `_source`), which itself has
an English and a French sub-field. Then `python student/load_data.py tickets` → 64 documents.
</details>

<details><summary>6.2: "batteries drained": 0 hits on <code>text</code>, 4 on <code>text.en</code>. Why T019?</summary>

```text
### 6.2a  "batteries drained" on text
GET velib-tickets/_search
{ "query": { "match": { "text": "batteries drained" } }, "size": 10 }

### 6.2b  "batteries drained" on text.en
GET velib-tickets/_search
{ "query": { "match": { "text.en": "batteries drained" } }, "size": 10 }
```

- **6.2a: 0 hits** on `text` (standard analyzer): no ticket contains the exact words `batteries` or `drained`.
- **6.2b: 4 hits** on `text.en`: T013, T046, T003 and **T019**. The english analyzer stems the query to
  `[batteri, drain]` and the tickets' `battery`, `drain` the same way.
- **T019 is French** ("Batterie à plat … batterie vide"). `_analyze` with `"field": "text.en"` on `batterie` gives
  `batteri` too: the English stemmer applies **suffix rules**, it does not know the language of the word. A happy
  accident here; with other words it gives false matches. Stemmers are rules, not dictionaries.
</details>

<details><summary>6.3: "vélos bloqués" with <code>operator: and</code>: 0 on <code>text</code>, 2 on <code>text.fr</code></summary>

```text
### 6.3a  "vélos bloqués" with operator and, on text
GET velib-tickets/_search
{ "query": { "match": { "text": { "query": "vélos bloqués", "operator": "and" } } } }

### 6.3b  "vélos bloqués" with operator and, on text.fr
GET velib-tickets/_search
{ "query": { "match": { "text.fr": { "query": "vélos bloqués", "operator": "and" } } } }
```

- **6.3a: 0 hits** on `text`: the standard analyzer keeps `vélos` and `bloqués`; the tickets say `vélo` (singular) and
  `bloqué` / `bloquée`. With `"operator": "and"` both words must match.
- **6.3b: 2 hits** on `text.fr`: T040 and T002. The french analyzer stems the query to `[vélo, bloqu]` and the tickets'
  `vélo`, `bloqué`, `bloquée` to the same stems.
- With the default `"operator": "or"`, every ticket containing `vélo` would match: `and` is how you ask for *all* the words.
</details>

<details><summary>6.4: search, filter, highlight and facets in one request</summary>

```text
GET velib-tickets/_search
{
  "query": { "bool": {
    "must":   [ { "multi_match": { "query": "payment refused", "type": "most_fields",
                                   "fields": ["text^2", "text.en", "text.fr"] } } ],
    "filter": [ { "term": { "station_id": "570185777" } } ] } },
  "highlight": { "require_field_match": false,
                 "fields": { "title.en": {}, "body.en": {}, "title.fr": {}, "body.fr": {} } },
  "aggs": { "cat": { "terms": { "field": "category" } } },
  "size": 5
}
```
- `most_fields` adds the scores of the three analyses: a ticket matched by the exact words (`text`, boosted `^2`) **and**
  by the stems ranks higher.
- The **filter** keeps one station without changing the scores (any station works; 570185777 has 2 payment tickets, T005
  matches).
- **Highlighting** needs the text of the field: `text` is filled by `copy_to` and is not in `_source`, so we highlight
  the source fields' sub-fields, with `require_field_match: false` (highlight the words of the query even in fields
  the query did not search). Result: `Kiosk <em>refuses</em> bank cards`.
- The **aggregation** runs on the hits of the same query: "search + facets" in one round trip, as on a shop website.
</details>
