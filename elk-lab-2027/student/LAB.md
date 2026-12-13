# ELK lab 2027: search and observe the Vélib' network with Elasticsearch 9 and Kibana

**Level:** core (ISEP 4th year). **Duration:** 3 h. **Stack:** Elasticsearch + Kibana 9.5.7 on your laptop (Docker).
**Before the session:** follow [`../SETUP.md`](../SETUP.md) until `python tools/check_env.py` prints `READY`.
It starts with **Python 3.10 or newer** (step 1 of SETUP.md: check it *before* any `pip install`).
The Docker image download is ~2 GB, so do not do it on the school Wi-Fi at 8:30.

You work in **Kibana Dev Tools** (the Console) for the requests: open
**<http://localhost:5601/app/dev_tools#/console>** and log in as `elastic` with the password of `compose/.env`
(`ELASTIC_PASSWORD=…`). Type a request on the left, run it with the ▶ button or Ctrl/Cmd + Enter, read the answer
on the right. The loading and checking scripts run in a **terminal**, in the lab venv.
*(Changed the Kibana port in SETUP.md? Replace `5601` in every link: `python tools/check_env.py` prints your links.)*

**You will be able to:** **predict** what an analyzer does to a text and **choose** `text` vs `keyword` in a mapping (Episode 1) · **write** full-text and filtered searches in Query DSL and **explain** a ranking (Episode 2) · **build** an ingest pipeline and a data stream with a lifecycle (Episode 3) · **answer** a question with aggregations and ES|QL (Episode 4) · **design** a Kibana dashboard that answers one question (Episode 5, reused in the project) (mapping to activities and checks: `review/05-alignment-map.md`).
Every command below is run **from the lab folder** (`elk-lab-2027/`).

## What you will build

```text
 data/station_information_*.json ──bulk──► velib-stations        (catalogue: text search, geo)
 velib-lab-data.zip (572 polls)  ──bulk──► velib-status          (DATA STREAM, time series)
                                   │        ▲ default_pipeline: velib-status-clean
                                   │        │   date → convert → rename → remove → flatten → ENRICH (station name) → quality flags
                                   │        └ ILM: rollover 7 d / delete 90 d
                                   └──────► Kibana dashboard (4 Lens panels) ◄── also shipped as velib-dashboard.ndjson
```

The data is the **same replay of the Vélib' feed** (16–17 Nov 2026, every 5 minutes, 198 stations) as the PySpark,
Kafka and Structured Streaming labs: you can compare your numbers with theirs.

| Time | Episode | You learn |
|---|---|---|
| 0:00–0:25 | 1. Analysis and mapping | analyzers, `text` vs `keyword`, multi-fields, strict mapping |
| 0:25–0:55 | 2. Query DSL | `match`, `bool` (must vs filter), `term` trap, geo, BM25 `explain` |
| 0:55–1:50 | 3. Ingest pipeline, enrich, data stream, ILM (index lifecycle management) | clean the feed **inside** Elasticsearch, time-series storage (**≈ 55 min**: the longest episode) |
| 1:50–2:20 | 4. Aggregations and ES\|QL | metrics on 111 600 records, two query languages (4.4 and 4.5c = go further if you are short of time) |
| 2:20–2:50 | 5. Kibana dashboard | a Lens panel by hand + import the full dashboard as saved objects |
| 2:50–3:00 | Wrap-up | what you would index for your project |
| stretch | 6. Full-text search on tickets | English / French analyzers, highlighting, facets |

**How each step is written.** Every step gives you, in this order: the **goal** (what we want and why, in the Vélib'
story), the **new words** (defined before they are used), **what to do** (with the request skeleton when the syntax is
new: replace each `___`), and **what you should see** (so you know it worked before running the checker).

Rules of the game: **predict before you run** (write your guess down, it is the fastest way to learn). When a request
fails, read the error: Elasticsearch error messages are precise.

### How you know you are right

> **How the checker gets your requests: Import once, Export before each check** (no copy-paste).
> 1. **Once, at the start of the lab**, in the Console
>    (**<http://localhost:5601/app/dev_tools#/console>**): **Import requests** (top right) > `student/console_start.txt`
>    > *Import and replace*. The editor now shows one `### 2.1a`, `### 2.1b`, … header per step (they are comments
>    for the Console), and the skeletons of Episode 3. Do not import it again later: Import replaces everything in the
>    editor.
> 2. Write and run each request **under its `###` header** (an empty section = "not done yet").
> 3. **Before each check**: **Export requests** (next to Import). It downloads `console_export.txt` (Chrome names the
>    next ones `console_export (1).txt`, …), then run `python student/check.py 2`.
>
> The checker reads the **newest** of `student/my_queries.es` and the `console_export*.txt` of your Downloads folder
> (also `/mnt/c/Users/<you>/Downloads` on WSL), prints which file it read and warns if that export is more than 2 h old.
> Browser saving elsewhere? `python student/check.py 2 --queries <path of the export>`, or paste your requests
> under the same `###` headers in `student/my_queries.es` (the fallback file).

<details><summary>Hint: "not done yet" although you wrote the request, or the checker reads an old file</summary>

Read the first line of the checker: `Your requests: …` names the file and its time. Not your last export? Click
**Export requests** again (the checker takes the newest file). Still "not done yet"? The request must sit **below**
its `### 2.1a` line and above the next `###` line; a request typed above the first header is not read. An export
without any `###` line is ignored (you skipped the Import): copy your requests, **Import** `student/console_start.txt`,
paste them back under their headers, Export.
</details>

- **`python student/check.py 2`** (the episode number; no number = the whole lab) checks your cluster and your
  requests, step by step: `✓` (right), `✗` (wrong, with a one-line hint) or `·` (empty: not started), then two lines:
  ```text
  Episode 2: 8 steps · checks: 6 right, 1 wrong, 1 empty
  Episode 2: 75% right · ✗ not done yet: fix the 1 wrong check above (hint printed next to it) and do the 1 empty step
  ```
  and, when everything is right, `Episode 2: 100% right · ✓ done, go to Episode 3`. It compares your results (hit
  counts, first documents, aggregation values) with reference values computed on the lab dataset. It is
  **read-only**: it never changes your cluster.
- **`student/ANSWERS.md`**: the explained answer of every question (`1.1` … `Q5`, `W`, `6.4`), each with the full
  request, folded. Open one **after** you tried: a wrong guess you correct teaches more than an answer you read first.
  Nothing here is graded.
- **Answer format of the written questions** (not machine-checked; your requests are): write your answer in your
  notes, in one to three sentences of your own; when a question asks *how many* or *which*, give the number with its
  unit (e.g. `12 hits`, `≈ 30 s`) or the exact field / index name as Elasticsearch prints it; then compare with
  `student/ANSWERS.md`.
- **Stuck because an earlier episode is not finished?** `python student/catchup.py 4` (the episode you want to start)
  rebuilds what it needs with the reference solution. It only rebuilds the episodes whose checks fail and asks
  before replacing anything.

> **PUT first, then load.** Each time a step loads data with `python student/load_data.py …`, the index (or, for
> `velib-status`, the template) must exist **before**: otherwise Elasticsearch would create the index by itself with
> guessed types. The loader refuses in that case and tells you which step's `PUT` to run first.

---

## Episode 1: analysis and mapping (25 min)

**The idea of this episode.** Elasticsearch does not search your text: it searches the **tokens** (the small pieces,
usually words) that an *analyzer* cut from it, once when the document is stored and once again on your query. The
*mapping* decides which analyzer each field gets. Get this right and search "just works"; get it wrong and a search
for `republique` misses `République`.

**1.1 What does an analyzer do to a sentence?**
- *Goal:* see that the default analyzer only cuts and lower-cases, while a language analyzer also removes small words
  and reduces words to their stem.
- *New words:* **analyzer** = the recipe that turns a text into tokens (a tokenizer that cuts, then filters that change
  the tokens); **token** = one piece of the result; **stop word** = a very common word an analyzer may drop (`the`,
  `are`); **stemming** = cutting a word to its root (`jumping` → `jump`).
- *Do:* predict the tokens on paper, then run:
  ```text
  POST _analyze
  { "analyzer": "standard", "text": "The 2 quick foxes are jumping" }

  POST _analyze
  { "analyzer": "english", "text": "The 2 quick foxes are jumping" }
  ```
  Then the same with `"analyzer": "french"` and `"text": "Les vélos électriques de la station République"`.
- *You should see:* each answer has a `tokens` list. standard → `the, 2, quick, foxes, are, jumping`; english →
  `2, quick, fox, jump`. **The standard analyzer does NOT stem and does not remove stop words** (some slides say
  otherwise: they are wrong).

**1.2 The accent trap.**
- *Goal:* understand why `republique` (typed without accent) does not find `République`, and build an analyzer that
  fixes it.
- *New words:* **elision** filter = removes the French article glued with an apostrophe (`l'Est` → `Est`);
  **asciifolding** filter = replaces accented letters by plain ones (`é` → `e`).
- *Do:* run `POST _analyze` with `"analyzer": "standard"` on `"Richard Lenoir - Republique / Molière - République"`.
  Then build an analyzer on the fly (no index needed):
  ```text
  POST _analyze
  { "tokenizer": "standard", "filter": ["elision", "lowercase", "asciifolding"],
    "text": "Gare de l'Est - Molière - République" }
  ```
- *You should see:* with standard, `republique` and `république` are **two different tokens**. With the custom chain:
  `gare, de, est, moliere, republique`. Question: what did `elision` and `asciifolding` each do?

**1.3 Write the mapping of the station catalogue `velib-stations`.**
- *Goal:* create the index that will hold the 1 526 Vélib' stations, with the right type for each field, **before**
  loading anything.
- *New words:* **index** = a named collection of documents (like a table); **mapping** = the schema of an index: the
  type of each field; **`text`** = analysed for full-text search (split into tokens); **`keyword`** = kept whole, as one
  token, for exact match, sorting and counting; **multi-field** = the same value indexed a second way under a
  sub-name (`name.keyword`); **shard / replica** = a piece of the index / a copy of it on another node;
  **`"dynamic": "strict"`** = refuse any document with a field the mapping does not list.
- *Do:* fill the `___` of this skeleton and run it. Requirements:
  - 1 shard and 0 replicas (one node only: a replica could never be placed, the index would stay *yellow*);
  - a custom analyzer `name_folded` = `standard` tokenizer, then filters `fr_elision`, `lowercase`, `asciifolding`;
  - `name` is `text` analysed with `name_folded`, with two sub-fields: `std` (`text`, analyzer `standard`, to compare)
    and `keyword` (`keyword`);
  - `station_id`, `station_code`, `rental_methods`: `keyword` (identifiers are never analysed, even if they look like
    numbers); `capacity`: `integer`; `location`: `geo_point` (a latitude/longitude point).
  ```text
  PUT velib-stations
  {
    "settings": {
      "number_of_shards": 1, "number_of_replicas": 0,
      "analysis": {
        "filter":   { "fr_elision": { "type": "elision", "articles_case": true,
                                      "articles": ["l","d","j","m","n","s","t","c","qu"] } },
        "analyzer": { "name_folded": { "type": "custom", "tokenizer": "___", "filter": ["___", "___", "___"] } }
      }
    },
    "mappings": {
      "dynamic": "strict",
      "properties": {
        "station_id":     { "type": "___" },
        "station_code":   { "type": "___" },
        "name":           { "type": "text", "analyzer": "___",
                            "fields": { "std":     { "type": "text", "analyzer": "___" },
                                        "keyword": { "type": "___" } } },
        "location":       { "type": "___" },
        "capacity":       { "type": "___" },
        "rental_methods": { "type": "___" }
      }
    }
  }
  ```
- *You should see:* `{"acknowledged": true, "shards_acknowledged": true, "index": "velib-stations"}`. A mistake? You
  cannot change an analyzer of an existing index: `DELETE velib-stations`, fix, `PUT` again.

**1.4 Same text, two fields.**
- *Goal:* see the analyzer of each field at work on a real station name.
- *Do:* run `POST velib-stations/_analyze` with `{ "field": "name", "text": "Gare de l'Est - Faubourg-Saint-Martin" }`,
  then the same with `"field": "name.std"`.
- *You should see:* one token differs between the two (`est` vs `l'est`). Question: which filter makes the difference?

**1.5 Load the stations (PUT first, then load).**
- *Goal:* fill `velib-stations` with the 1 526 stations of today's catalogue.
- *New words:* **bulk API** = one HTTP request that sends thousands of documents at once (the loader uses it).
- *Do:* in the terminal (1.3 must be done: the loader refuses if `velib-stations` does not exist):
  ```bash
  python student/load_data.py stations
  ```
  then in the Console: `GET velib-stations/_count`.
- *You should see:* `stations: 1526 sent -> {201: 1526}` and `"count": 1526`.

**1.6 What does `strict` protect you from?**
- *Goal:* see a bad document being refused instead of silently changing your mapping.
- *Do:* `POST velib-stations/_doc` with the body `{ "station_id": "x", "name": "Test", "colour": "green" }`.
- *You should see:* HTTP 400 `strict_dynamic_mapping_exception`: a typo in a producer will not silently create a field.
  `_count` stays 1 526.

**Q1.** Why is `station_id` a `keyword` and not an `integer`? Give two reasons.

> **Check your episode:** `python student/check.py 1` → `Episode 1: 100% right · ✓ done, go to Episode 2`.
> Questions 1.1, 1.2, 1.4, 1.6 and Q1: compare with `student/ANSWERS.md`.

---

## Episode 2: Query DSL (30 min)

**The idea of this episode.** You ask questions to `velib-stations` in the **Query DSL**, the JSON language of
`_search`. From now on, write each request under its header in the Console (`### 2.1a`, `### 2.1b`, …), then
**Export requests** before `check.py`: the checker runs your request and compares your result with the reference.

**2.1 Search `republique` in two fields.**
- *Goal:* prove that the analyzer of the **field you search** decides what matches.
- *New words:* **`match` query** = full-text search: your text is analysed with the field's analyzer, then the tokens
  are looked up; **hit** = one document found.
- *Do:* **2.1a** search `republique` in `name.std`, then **2.1b** in `name`:
  ```text
  GET velib-stations/_search
  { "query": { "match": { "___": "republique" } }, "size": 20 }
  ```
- *You should see:* `hits.total.value` = **2** on `name.std` (only the names written without an accent), **23** on
  `name`. Question: why?

**2.2 Same question, two syntaxes.**
- *Goal:* translate a quick URL search into the JSON form you will use in code.
- *New words:* **URI search** = the query written in the URL (`?q=field:value`, Lucene syntax).
- *Do:* run `GET velib-stations/_search?q=name:gare`, then write the same question as a `match` query on `name` in a
  JSON body (under `### 2.2`).
- *You should see:* the same total both ways: **65** stations.

**2.3 Text condition + number condition.**
- *Goal:* stations whose name contains *gare* **and** that have at least 40 docks, biggest first.
- *New words:* **`bool` query** = combines clauses; **`must`** = the document must match, and the clause adds to the
  relevance **score**; **`filter`** = the document must match, but the clause gives **no score** (yes/no) and can be
  cached; **`range`** = a numeric or date interval (`gte` = greater than or equal).
- *Do:* put the text in `must` and the number in `filter`:
  ```text
  GET velib-stations/_search
  {
    "query": { "bool": {
      "must":   [ { "match": { "name": "___" } } ],
      "filter": [ { "range": { "capacity": { "gte": ___ } } } ]
    } },
    "sort": [ { "capacity": "desc" } ],
    "size": 5
  }
  ```
- *You should see:* **24** hits; first `Gare d'Austerlitz - Pont Charles de Gaulle`. Question: what is the difference
  between `must` and `filter` for the score and for the cache?

**2.4 The classic `term` trap.**
- *Goal:* understand why an exact-match query finds nothing on a `text` field.
- *New words:* **`term` query** = exact lookup of one token, **without** analysing your input.
- *Do:* **2.4a** `{ "query": { "term": { "name": "Gare du Nord - La Chapelle" } } }`, then **2.4b** the same on
  `name.keyword`.
- *You should see:* **0** hits, then **1**. Question: why 0 on `name`?

**2.5 Geo search.**
- *Goal:* the 5 stations closest to Notre-Dame (48.8530, 2.3499) within 500 m, nearest first, with the distance in
  metres.
- *New words:* **`geo_distance`** = filter "within N metres of a point" on a `geo_point` field; **`_geo_distance`
  sort** = order by distance and return it in each hit's `sort` value.
- *Do:*
  ```text
  GET velib-stations/_search
  {
    "query": { "bool": { "filter": [
      { "geo_distance": { "distance": "___", "location": { "lat": 48.8530, "lon": 2.3499 } } } ] } },
    "sort": [ { "_geo_distance": { "location": { "lat": 48.8530, "lon": 2.3499 }, "order": "___", "unit": "m" } } ],
    "size": 5
  }
  ```
- *You should see:* `hits.total.value` = **13** stations within 500 m; first `Arcole - Notre-Dame`, `sort` ≈ **105**
  (metres).

**2.6 Why is this document ranked where it is?**
- *Goal:* read how Elasticsearch scored one station.
- *New words:* **BM25** = the scoring formula of Elasticsearch: rare words weigh more (IDF), repeated words count with
  diminishing returns (TF), short fields count more (field length); **`_explain`** = shows that computation for one
  document.
- *Do:* `GET velib-stations/_explain/1063984816` with the body `{ "query": { "match": { "name": "gare nord" } } }`.
- *You should see:* `"matched": true` and a score ≈ **7.15**, the sum of one weight per word. Find the three
  ingredients of BM25 in the explanation (term frequency, inverse document frequency, field length).

**Q2.** `from` + `size` cannot go beyond 10 000 hits. How do you page through all the stations? (Hint: `search_after`.)

> **Check your episode:** `python student/check.py 2` → `Episode 2: 100% right · ✓ done, go to Episode 3`.

---

## Episode 3: ingest pipeline, enrich, data stream, ILM (≈ 55 min)

**The idea of this episode.** The raw Vélib' feed is messy: Unix timestamps, numbers where we want text, `0/1` instead
of `true/false`, a nested list of bike types, duplicated camelCase fields, and each record has only a `station_id`
(no name). We clean it **inside Elasticsearch**, at the moment each document arrives, so every producer (this
script, a Kafka connector, Airflow…) gets the same cleaning.

- **ingest pipeline** = a list of small steps that Elasticsearch runs on each document **before** storing it;
- **processor** = one step of a pipeline (`date`, `convert`, `rename`, `remove`, `script`, `enrich`…);
- **`_simulate`** = runs a pipeline on test documents and shows the result **without storing anything**.

**The order of the episode** (each step needs the previous one): reference index (3.1) → enrich policy (3.2) →
pipeline, built in 3 small tested steps (3.3a, 3.3b, 3.3c) → full test (3.4) → lifecycle policy (3.5) → index
template (3.6) → load (3.7). The skeletons of 3.1–3.6 are already in your Console (imported from
`student/console_start.txt`).

**3.1 A reference index of the stations.**
- *Goal:* each status record will need the name and capacity of its station; we first store the **station list
  delivered with the replay** (198 stations, as they were on 16–17 Nov) in its own index.
- *Do:* run the `PUT velib-station-ref` of your Console (fill the 3 `___` types: `station_id` must be `keyword` to
  match the pipeline later; `location` is a `geo_point`; `capacity` an `integer`), **then** load (PUT first, then load):
  ```bash
  python student/load_data.py station-ref
  ```
- *You should see:* `station-ref: 198 sent -> {201: 198}; count in velib-station-ref = 198`.

**3.2 Teach Elasticsearch how to look a station up.**
- *Goal:* each status record only has a `station_id`; we want the station name, location and capacity copied into
  it. Elasticsearch calls this **enriching**, and it needs a recipe first: the **enrich policy**.
- *New words:* **enrich policy** = says "in index `velib-station-ref`, find the document whose `station_id` equals the
  record's value, and copy fields `name`, `location`, `capacity`"; **`_execute`** = builds a fast, read-only copy of
  the reference index that the pipeline will read. *A policy cannot be edited (immutable): to change it, delete it and
  create it again. If the reference data changes, `_execute` again.*
- *Do:*
  ```text
  PUT _enrich/policy/velib-station-ref-policy
  { "match": { "indices": "velib-station-ref", "match_field": "___",
               "enrich_fields": ["name", "location", "capacity"] } }

  POST _enrich/policy/velib-station-ref-policy/_execute
  ```
- *You should see:* `{"acknowledged": true}`, then `{"status": {"phase": "COMPLETE"}}`.
  `python student/check.py 3` → `✓ 3.2`.

**3.3 The pipeline `velib-status-clean`, in three tested steps.** You do **not** write it from a blank page: the
skeleton is in your Console under `### 3.3a`. You write only the simple processors, the `enrich` processor, and you
fix **one** bug in the quality script. The two Painless scripts (the small Java-like language of Elasticsearch) are
given: **read them**, that is the learning.

<details><summary>Why this order of processors? (3 lines each)</summary>

- **`convert` before `enrich`.** The feed sends `station_id` as a number (`1063984816`), the reference index stores it as
  a `keyword` (text). `enrich` compares the record's value with the reference: it must already be the string
  `"1063984816"`, or no station is found.
- **The quality script after `enrich`.** The script compares the number of bikes with the station's capacity
  (`ctx.station.capacity`) and flags unknown stations (`ctx.station == null`). Both only exist once `enrich` has run:
  before it, every record would look "unknown".
- **`date` first, `remove poll_ts` after it.** `@timestamp` is computed from `poll_ts`; only then can `poll_ts` be
  removed. A processor reads the document as the previous processors left it.
</details>

**3.3a Step a: the simple processors.**
- *Goal:* turn the Unix time into a real date, make `station_id` a string, and tidy the fields.
- *New words:* **`date` processor** = parses a field (`formats: ["UNIX"]` = seconds since 1970) and writes a date;
  **`@timestamp`** = the field name Elasticsearch expects for the time of an event; **`convert`** = changes a field's
  type (`string`, `integer`…). `rename`, `remove` and the flatten script are given.
- *Do:* under `### 3.3a`, fill the **3 blanks** of the `PUT _ingest/pipeline/velib-status-clean`: the first `date`
  reads `poll_ts` and writes `@timestamp`; `convert` turns `station_id` into a `string`. Run the PUT, then the
  `_simulate` just below it (one test record of station 1063984816).
  ```text
  { "date":    { "field": "___", "formats": ["UNIX"], "target_field": "___" } },
  { "convert": { "field": "station_id", "type": "___" } },
  ```
- *You should see:* in the `_simulate` answer, `docs[0].doc._source` has `"@timestamp": "2026-11-16T07:00:15.000Z"`,
  `"station_id": "1063984816"` (with quotes: a string), `"station_code": "10041"`, `bikes_mechanical: 3`,
  `bikes_ebike: 2`, `"is_renting": true`, and **no** `poll_ts`, `stationCode` or `error`.
  `python student/check.py 3` → `✓ 3.3a`.

<details><summary>Hint 3.3a</summary>

An `error.message` in the `_simulate` answer names the processor that failed: `field [___] not present` = a blank is
still there. `type [___] not supported` on the PUT = the `convert` type is still a blank. The type names of `convert`
are `integer`, `long`, `float`, `double`, `string`, `boolean`, `ip`, `auto`.
</details>

**3.3b Step b: enrich each record with its station.**
- *Goal:* copy the station's `name`, `location` and `capacity` into each record, under a field `station`.
- *New words:* **`enrich` processor** = applies an enrich policy (3.2) to one document: `field` = the field of the
  record to look up, `target_field` = where to put what it found.
- *Do:* add this processor at the **end** of the `processors` list of your PUT (after the flatten script: put a comma
  after its `}`), fill the 3 blanks, run the PUT again, then the `_simulate` under `### 3.3b`:
  ```text
  { "enrich": { "policy_name": "___", "field": "___", "target_field": "___", "ignore_missing": true } }
  ```
  (`target_field` is `station`: the template of 3.6 expects that name.)
- *You should see:* a `station` object: `"name": "Gare du Nord - La Chapelle"`, `"capacity": 18`, a `location`.
  `python student/check.py 3` → `✓ 3.3b`.

<details><summary>Hint 3.3b</summary>

No `station` at all: the policy name is wrong, the policy was not executed (3.2), or `station_id` is still a number
(the `convert` of 3.3a must come **before** `enrich`). An error "policy … does not exist" on the PUT = check the name
with `GET _enrich/policy`.
</details>

**3.3c Step c: the data-quality script (given, with one bug to fix).**
- *Goal:* flag the records we cannot trust, and compute how full each station is.
- *New words:* **`fill_rate`** = bikes / (bikes + free docks), between 0 and 1; **`quality_flags`** = a list of
  problems found on the record; **`is_valid`** = true when the list is empty; **`ctx`** = the document inside a
  Painless script.
- *Do:* add this script at the **end** of the processors (after `enrich`), run the PUT again, then the `_simulate`
  under `### 3.3c` (two records: a normal one, and a broken one with -1 bikes of a station missing from the reference):
  ```text
  { "script": {
      "description": "data quality flags + fill rate (GIVEN, with ONE bug to find)",
      "source": """
        List q = new ArrayList();
        int b = ctx.num_bikes_available;
        int d = ctx.num_docks_available;
        if (b < 0) { q.add('negative_value'); }
        if (ctx.station == null) { q.add('unknown_station'); }
        else if (b > ctx.station.capacity) { q.add('over_capacity'); }
        if (b >= 0 && b + d > 0) { ctx.fill_rate = b / (b + d); }
        ctx.quality_flags = q;
        ctx.is_valid = q.isEmpty();
      """ } }
  ```
  Read the `fill_rate` of the normal record (5 bikes, 12 docks). It should be 5 / 17 ≈ 0.294. **Find the bug and fix
  it** (one change on one line).
- *You should see (after the fix):* record 1: `"fill_rate": 0.29411764705882354`, `"quality_flags": []`,
  `"is_valid": true`; record 2: `"quality_flags": ["negative_value", "unknown_station"]`, `"is_valid": false`, no
  `fill_rate`. `python student/check.py 3` → `✓ 3.3c`.

<details><summary>Hint 3.3c</summary>

Before the fix you get `"fill_rate": 0`. `b` and `d` are `int`: what is `5 / 17` in Java or Painless?
If still stuck after 3 minutes: an `int / int` division is an **integer** division (5 / 17 = 0). Make one side a
`double` before dividing.
</details>

**3.4 The full test before loading 114 000 documents.**
- *Goal:* be sure the whole pipeline is right **before** the first load: documents already stored never go through
  the pipeline again.
- *Do:* run `python student/check.py 3`: it runs **your** pipeline on the two test records with `_simulate` (nothing
  is written).
- *You should see:* `✓ 3.3a`, `✓ 3.3b`, `✓ 3.3c`. **All three green before 3.7**, otherwise you would load
  half-cleaned documents.

**3.5 A lifecycle policy for the time series.**
- *Goal:* status records pile up every 5 minutes for ever; we want Elasticsearch to start a new storage index every
  week (or every 10 GB) and to delete the data after 90 days, automatically.
- *New words:* **ILM** (index lifecycle management) = rules that move an index through **phases** as it ages; **hot
  phase** = the index is being written and searched; **rollover** = close the current index for writing and start a
  new one when it is too old (`max_age`) or too big (`max_primary_shard_size`); **delete phase** = delete the index
  once it reaches `min_age`.
- *Do:*
  ```text
  PUT _ilm/policy/velib-status-ilm
  {
    "policy": {
      "phases": {
        "hot":    { "actions": { "rollover": { "max_age": "___", "max_primary_shard_size": "___" } } },
        "delete": { "min_age": "___", "actions": { "delete": {} } }
      }
    }
  }
  ```
  with a rollover at 7 days (`7d`) or 10 GB (`10gb`) and a delete at 90 days (`90d`).
- *You should see:* `{"acknowledged": true}`. Question: from which moment are the 90 days counted (the date of the
  data, or something else)?

**3.6 An index template that turns `velib-status` into a data stream.**
- *Goal:* when the loader writes the first record to `velib-status`, Elasticsearch must create it **with our settings
  and our mapping**: a data stream, the cleaning pipeline, the lifecycle policy, and strict types for the cleaned
  document. A template is how you say that **in advance**.
- *New words:* **index template** = settings + mapping applied automatically to any new index whose name matches
  `index_patterns`; **data stream** = one name (`velib-status`) in front of hidden, time-ordered backing indices
  (`.ds-velib-status-…`), made for append-only time series (logs, metrics, sensor readings) and required for rollover;
  **priority** = when several templates match a name, the highest priority wins (500 beats Elasticsearch's built-in
  templates); **`index.default_pipeline`** = the pipeline every write goes through, without the producer asking.
- *Do:* under `### 3.6`, complete the skeleton: the `index_patterns`, the empty `data_stream` object, the two settings
  that link the lifecycle policy (3.5) and the pipeline (3.3), and the 5 `___` types of the mapping. The mapping
  describes the **cleaned** document (what the pipeline outputs), and it is `strict`: if the pipeline forgot a field,
  the load will fail loudly.
  ```text
  PUT _index_template/velib-status
  {
    "index_patterns": ["___"],
    "data_stream": {},
    "priority": 500,
    "template": {
      "settings": {
        "number_of_shards": 1, "number_of_replicas": 0,
        "index.lifecycle.name": "___",
        "index.default_pipeline": "___"
      },
      "mappings": {
        "dynamic": "strict",
        "properties": {
          "@timestamp":          { "type": "___" },
          "last_reported":       { "type": "date" },
          "station_id":          { "type": "___" },
          "station_code":        { "type": "keyword" },
          "num_bikes_available": { "type": "integer" },
          "num_docks_available": { "type": "integer" },
          "bikes_mechanical":    { "type": "integer" },
          "bikes_ebike":         { "type": "integer" },
          "is_installed":        { "type": "boolean" },
          "is_renting":          { "type": "boolean" },
          "is_returning":        { "type": "boolean" },
          "fill_rate":           { "type": "___" },
          "quality_flags":       { "type": "___" },
          "is_valid":            { "type": "___" },
          "poll_file":           { "type": "keyword" },
          "station": { "properties": {
            "station_id": { "type": "keyword" },
            "name":       { "type": "text", "fields": { "keyword": { "type": "keyword" } } },
            "location":   { "type": "geo_point" },
            "capacity":   { "type": "integer" } } },
          "error": { "properties": { "message": { "type": "text" } } }
        }
      }
    }
  }
  ```
  (`velib-status*` as the pattern; `float` for a share, `keyword` for a list of flags, `boolean` for a yes/no.)
- *You should see:* `{"acknowledged": true}`. Nothing is created yet: the data stream appears with the first document
  of 3.7. `python student/check.py 3` → `✓ 3.6`.

**3.7 Load the status records (template first, then load).**
- *Goal:* send the 570 readable polls of the replay (114 000 records) through the pipeline into the data stream.
- *Do:* check that `python student/check.py 3` shows 3.3a–3.6 all ✓, then in the terminal (a few seconds):
  ```bash
  python student/load_data.py status
  ```
  The loader refuses to start if the 3.6 template is missing or has no data stream / pipeline: do 3.6 first.
- *You should see:* `570 polls read, 114000 documents sent` / `created (201): 111600  duplicates refused (409): 2400` /
  `unreadable files skipped: 2` / `count in velib-status = 111600`.
  The 2 400 refusals are **on purpose**: the replay contains polls whose content was sent twice. Each document has
  the id `<station_id>-<poll_ts>` and is sent with `op_type: create`, so a duplicate is refused instead of counted
  twice (idempotent ingestion). The 2 corrupt JSON files are the same ones the PySpark lab finds.
- *Then:* run the loader a second time. What happens? Explore what you built: `GET _data_stream/velib-status`,
  `GET .ds-velib-status-*/_ilm/explain`, and one document of station `1063984816`:
  ```text
  GET velib-status/_search
  { "size": 1, "query": { "term": { "station_id": "1063984816" } }, "sort": [ { "@timestamp": "asc" } ] }
  ```
  It must show `station.name`, a `fill_rate` and `is_valid: true`.

> **Fixed your pipeline after loading?** Documents already stored never go through the pipeline again, and loading a
> second time changes nothing (every document is refused as a duplicate, 409). So the stored documents stay
> un-cleaned for ever, and 3.7b fails. Way out: in the Console `DELETE _data_stream/velib-status` (the template, the
> pipeline and the policies stay), check 3.3 with `python student/check.py 3`, then load again.
>
> **The checker says "velib-status is a plain index, not a data stream"?** A load ran before the 3.6 template existed,
> so Elasticsearch created a plain index `velib-status` with guessed types and no pipeline. Way out: `DELETE
> velib-status` (the template stays), then load again.

**Q3.** Data stream vs a plain index: name two operations that a data stream forbids or changes, and why that
is right for logs and metrics.

> **Check your episode:** `python student/check.py 3` → `Episode 3: 100% right · ✓ done, go to Episode 4` (9 steps:
> the checker runs your pipeline on the two test records of 3.3c itself, with `_simulate`: nothing is written).

---

## Episode 4: aggregations and ES|QL (30 min)

**The idea of this episode.** Now that 111 600 clean records are stored, you compute numbers over them, first with
**aggregations** (the analytics part of the Query DSL), then with **ES|QL**, a piped query language.

- **aggregation** = a computation over the matching documents (`terms` = count per value, `avg`, `percentiles`…);
  **bucket** = one group of documents in the result (one value, one hour…); `"size": 0` = "I only want the
  aggregations, no hits".

**4.1 How many records are bad, and why?**
- *Goal:* count the records per quality flag and per `is_valid`, to know how much of the feed we can trust.
- *Do:*
  ```text
  GET velib-status/_search
  { "size": 0,
    "aggs": { "flags": { "terms": { "field": "___" } },
              "valid": { "terms": { "field": "___" } } } }
  ```
- *You should see:* `unknown_station` 1 116, `negative_value` 18, `over_capacity` 14; valid 110 452 / invalid 1 148.
  These are the same numbers as the PySpark lab's `_truth.json`.

**4.2 How full are the stations hour by hour?**
- *Goal:* the average `fill_rate` per hour on Monday 16 Nov (Paris time), on valid records of renting stations.
- *New words:* **`date_histogram`** = one bucket per time interval (`calendar_interval: 1h`); **`time_zone`** = where the
  buckets start (dates are stored in UTC).
- *Do:* filter (`is_valid` true, `is_renting` true, `@timestamp` from `2026-11-16T00:00:00+01:00` to
  `2026-11-17T00:00:00+01:00`), then:
  ```text
  "aggs": { "per_hour": {
      "date_histogram": { "field": "@timestamp", "calendar_interval": "1h", "time_zone": "___" },
      "aggs": { "avg_fill": { "avg": { "field": "___" } } } } }
  ```
- *You should see:* 24 buckets; 00:00 → **0.403** … 10:00 → **0.448**. Without `time_zone` the buckets are UTC (Paris
  = UTC+1 in November).

**4.3 Which stations are most often empty?**
- *Goal:* the 5 stations with the highest share of polls with 0 bikes (valid records of renting stations).
- *New words:* **sub-aggregation** = an aggregation computed inside each bucket; **`bucket_script`** = computes a value
  per bucket from other aggregations (here a share); **`bucket_sort`** = sorts the buckets by such a value (a *pipeline
  aggregation*, computed after the others).
- *Do:* `terms` on `station.name.keyword` (size 500, more than the 198 stations) → inside: a `filter` on
  `num_bikes_available` = 0, a `bucket_script` that divides its count by the bucket's `_count`, a `bucket_sort`
  descending, size 5. First try to sort with `"order": { "empty_share": "desc" }` inside `terms`: what does
  Elasticsearch say?
- *You should see:* Victor Cousin - Cujas 0.229, Édouard Vaillant - Place Jean Jaurès 0.192, then Mornay - Sully and
  Mairie du 12ème 0.188.

**4.4 (go further if short of time) Percentiles and distinct count.**
- *Goal:* the typical fill rate (5th, 50th, 95th percentiles) and the number of distinct stations, on valid records.
- *New words:* **percentile** = the value below which N% of the records fall; **`cardinality`** = number of distinct
  values (an estimate, HyperLogLog++).
- *Do:* `"percentiles": { "field": "fill_rate", "percents": [5, 50, 95] }` and `"cardinality": { "field":
  "station_id" }`, with `"query": { "term": { "is_valid": true } }`.
- *You should see:* ≈ 0.003–0.008 / 0.429 / 0.955, and 198 stations (percentiles are estimates: the 5th moves between
  runs).

**4.5 ES|QL, the piped query language.**
- *Goal:* answer the same kind of questions with a readable pipe of commands (`FROM | WHERE | EVAL | STATS | SORT`).
- *New words:* **ES|QL** = Elasticsearch's query language, one command per line, each working on the table the
  previous one produced; run it in Discover (<http://localhost:5601/app/discover>, then *Query in ES|QL* in the
  toolbar) or in the Console with `POST _query?format=txt`.
- *Do:* run this first one as it is:
  ```text
  POST _query?format=txt
  { "query": """
      FROM velib-status
      | STATS records = COUNT(*) BY quality_flags
      | SORT records DESC
  """ }
  ```
1. **4.5a** Rewrite 4.3 in ES|QL: `WHERE is_valid AND is_renting`, `EVAL empty = CASE(num_bikes_available == 0, 1, 0)`,
   `STATS polls = COUNT(*), empty_polls = SUM(empty) BY station.name.keyword`, `EVAL empty_share = …`, `SORT`, `LIMIT 5`.
   Compute the share as `empty_polls / polls` first. *You should see* 0 everywhere: why? Fix it with `TO_DOUBLE`.
   *Then you should see* the same top 5 as 4.3 (0.229 first).
2. **4.5b** The hour of the day (Paris) with the highest share of empty stations: `EVAL hour =
   DATE_EXTRACT("hour_of_day", @timestamp)`, `STATS … BY hour`, and the request parameter `"time_zone":
   "Europe/Paris"` next to `"query"` in the body.
   *You should see:* 09:00 (0.1019), 10:00 (0.0902), 21:00 (0.0842): the morning commute empties the stations.
3. **4.5c (go further if short of time) LOOKUP JOIN.** The `unknown_station` records have no name (the pipeline found
   no station). Can today's catalogue (`velib-stations`) name them?
   - *New words:* **lookup index** = a small index (`"index.mode": "lookup"`) that ES|QL can join at query time;
     **`LOOKUP JOIN`** = adds the columns of the lookup index whose key equals the row's key.
   - *Do:* under `### 4.5c-1` create the lookup index and copy the catalogue into it:
     ```text
     PUT velib-station-lookup
     { "settings": { "index.mode": "lookup", "number_of_replicas": 0 },
       "mappings": { "properties": { "station_id": { "type": "keyword" }, "name": { "type": "keyword" },
                                     "capacity": { "type": "integer" } } } }

     POST _reindex?refresh=true
     { "source": { "index": "velib-stations", "_source": ["station_id", "name", "capacity"] },
       "dest":   { "index": "velib-station-lookup" } }
     ```
     then under `### 4.5c` the query: `FROM velib-status | WHERE "unknown_station" == quality_flags | STATS records =
     COUNT(*) BY station_id | LOOKUP JOIN velib-station-lookup ON station_id`.
   - *You should see:* 2 stations (558 records each): Hôtel de ville de Fontenay-sous-Bois and Louis Pasteur - Albert
     Petit. They exist in today's catalogue but not in the reference file of the replay: the reference was stale.

**Q4.** Query DSL aggregations or ES|QL: which one would you put in a Python job, which one in a notebook?
What can't ES|QL do here that the enrich pipeline did?

> **Check your episode:** `python student/check.py 4` → `Episode 4: 100% right · ✓ done, go to Episode 5`
> (`4.5c-1` = the lookup index, read from your cluster; `4.5c` = your query).

---

## Episode 5: Kibana dashboard (30 min)

**The idea of this episode.** A dashboard answers **one question** for one user. You build one panel by hand, then
import a complete dashboard that was saved as a file.

**5.1 A data view and a first chart, by hand.**
- *Goal:* see the average fill rate over the two days of the replay, on valid records.
- *New words:* **data view** = tells Kibana which indices to read and which field is the time; **Discover** = the page
  to browse documents; **Lens** = Kibana's drag-and-drop chart editor; **KQL** = the small filter language of the search
  bar (`is_valid : true`).
- *Do:* Data views (<http://localhost:5601/app/management/kibana/dataViews>) > *Create data view*: name and index
  pattern `velib-status`, time field `@timestamp`. In Discover (<http://localhost:5601/app/discover>) set the time range
  to **16 Nov 2026 00:00 → 18 Nov 2026 00:00** (the replay is in the past: with the default "Last 15 minutes" you see
  nothing). Then Dashboards (<http://localhost:5601/app/dashboards>) > *Create dashboard* > *Create visualization*
  (**Lens**): drag `@timestamp` to the horizontal axis and `fill_rate` to the vertical one (choose *Average*), add the
  filter `is_valid : true`, **Save** the dashboard (any name).
- *You should see:* one line over the two days of the replay (values between 0 and 1).
  `python student/check.py 5` → `✓ 5.1a`, `✓ 5.1b`.

**5.2 Import the shipped dashboard.**
- *Goal:* get a complete dashboard in one command, the way teams move dashboards between environments.
- *New words:* **saved objects** = everything Kibana stores (data views, visualizations, dashboards); **NDJSON** = one
  JSON object per line, the export format of saved objects.
- *Do:* `python tools/kibana_dashboard.py check`, or Saved objects (<http://localhost:5601/app/management/kibana/objects>)
  > *Import* > `kibana/velib-dashboard.ndjson`.
- *You should see:* `"successCount": 6` (1 data view, 4 Lens, 1 dashboard) and `CHECK OK`. Open *Vélib' network - ELK
  lab 2027*: records (110 452 valid), fill rate over time, top 10 empty stations, quality flags. It should look like
  `kibana/dashboard-preview.png`.

**5.3 Change it and look inside the file.**
- *Goal:* understand what links a dashboard to its panels and the panels to the data.
- *Do:* edit one panel of the imported dashboard (e.g. split the fill-rate line by `bikes_ebike > 0`, or add a map of
  `station.location`), **save the dashboard**, then export it again (Saved objects > select it > *Export*, *include
  related objects*). Open the NDJSON file in a text editor.
- *You should see:* one line per object, each with an `id` and a `references` list. Question: what links the
  dashboard to its panels and the panels to the data view?

**Q5.** Why ship a dashboard as NDJSON in Git rather than "build it again by clicking" for each environment?

> **Check your episode:** `python student/check.py 5` → `Episode 5: 100% right · ✓ done, go to Episode 6`.

---

## Wrap-up (10 min)

**W.** For your **project**: which fields of your data are `text`, which are `keyword`? Which cleaning belongs in an ingest
pipeline and which in Spark/Airflow? Which 3 panels would your dashboard need?

Stop the stack when you are done: `cd compose && docker compose down` (data kept) or `docker compose down -v` (reset).

---

## Episode 6 (stretch): full-text search on maintenance tickets

**The idea of this episode.** `data/tickets.json` = 64 **synthetic** maintenance tickets, in English and French. One
text field, analysed three ways, lets one search work in both languages.

**6.1 One text, three analyses (PUT first, then load).**
- *Goal:* an index `velib-tickets` where the title and body of a ticket are searchable as plain words, as English stems
  and as French stems.
- *New words:* **`copy_to`** = also index this field's value into another field (here `title` and `body` into one field
  `text`); **sub-fields `text.en` / `text.fr`** = the same text analysed with the `english` / `french` analyzer.
- *Do:* write `PUT velib-tickets` (1 shard, 0 replicas, strict): `ticket_id`, `station_id`, `lang`, `category` =
  `keyword`; `created_at` = `date`; `title` and `body` = `text` with `"copy_to": "text"`; `text` = `text` with two
  sub-fields `en` (analyzer `english`) and `fr` (analyzer `french`). Skeleton of one field:
  ```text
  "title": { "type": "text", "copy_to": "___" },
  "text":  { "type": "text", "fields": { "en": { "type": "text", "analyzer": "___" },
                                         "fr": { "type": "text", "analyzer": "___" } } }
  ```
  **Then** load: `python student/load_data.py tickets` (the loader refuses if `velib-tickets` does not exist yet: an
  early load would auto-create it, and your PUT would then fail with `resource_already_exists_exception`).
- *You should see:* `tickets: 64 sent -> {201: 64}; count in velib-tickets = 64`.

**6.2 English stemming.**
- *Goal:* find the tickets about drained batteries, whatever the word form.
- *Do:* `match` `"batteries drained"` on `text` (**6.2a**), then on `text.en` (**6.2b**). Then `POST velib-tickets/_analyze`
  with `"field": "text.en"` on `"batteries"` and on `"batterie"`.
- *You should see:* 0 hits, then 4 (T013, T046, T003 and… T019, a French one!). Question: why does T019 match?

**6.3 French stemming and `operator: and`.**
- *Goal:* tickets that mention **both** bikes and blocked, in French.
- *New words:* **`"operator": "and"`** = every word of the query must match (the default `or` needs only one).
- *Do:* `{ "match": { "text": { "query": "vélos bloqués", "operator": "and" } } }` (**6.3a**), then on `text.fr`
  (**6.3b**).
- *You should see:* 0 hits, then 2 (T040, T002).

**6.4 Search, filter, highlight and facets in one request.**
- *Goal:* the search page of a support tool: one query that returns the best tickets, the words highlighted, and the
  count per category.
- *New words:* **`multi_match`** (`most_fields`) = the same text searched in several fields, scores added;
  **highlight** = returns the matched words wrapped in `<em>`; **facet** = a `terms` aggregation shown next to the
  results.
- *Do:* one request: `bool` with `must` = `multi_match` of `"payment refused"` over `text^2`, `text.en`, `text.fr`;
  `filter` = `term` on one `station_id` (e.g. `570185777`); `highlight` on `title.en`, `body.en`, `title.fr`,
  `body.fr` with `"require_field_match": false`; `aggs` = `terms` on `category`.
- *You should see:* T005 with a highlight such as `Kiosk <em>refuses</em> bank cards`, and a `category` bucket list.

> **Check your episode:** `python student/check.py 6` → `Episode 6: 100% right · ✓ done, the core lab is finished`.

This episode is the starting point of the advanced lab (semantic search: what if the words do not match at all?).

---
*Explained answers: `student/ANSWERS.md` (open after you tried). Progress: `python student/check.py`. The teacher
has the solution files and the real output of every request.*
