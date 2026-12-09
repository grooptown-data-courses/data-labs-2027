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
                                   │        │   date → rename → script → ENRICH (velib-station-ref) → quality flags
                                   │        └ ILM: rollover 7 d / delete 90 d
                                   └──────► Kibana dashboard (4 Lens panels) ◄── also shipped as velib-dashboard.ndjson
```

The data is the **same replay of the Vélib' feed** (16–17 Nov 2026, every 5 minutes, 198 stations) as the PySpark,
Kafka and Structured Streaming labs: you can compare your numbers with theirs.

| Time | Episode | You learn |
|---|---|---|
| 0:00–0:25 | 1. Analysis and mapping | analyzers, `text` vs `keyword`, multi-fields, strict mapping |
| 0:25–0:55 | 2. Query DSL | `match`, `bool` (must vs filter), `term` trap, geo, BM25 `explain` |
| 0:55–1:35 | 3. Ingest pipeline, enrich, data stream, ILM (index lifecycle management) | clean the feed **inside** Elasticsearch, time-series storage |
| 1:35–2:15 | 4. Aggregations and ES\|QL | metrics on 111 600 records, two query languages |
| 2:15–2:50 | 5. Kibana dashboard | a Lens panel by hand + import the full dashboard as saved objects |
| 2:50–3:00 | Wrap-up | what you would index for your project |
| stretch | 6. Full-text search on tickets | English / French analyzers, highlighting, facets |

Rules of the game: **predict before you run** (write your guess down, it is the fastest way to learn), and compare with
the "Check" lines. When a request fails, read the error: Elasticsearch error messages are precise.

### How you know you are right

> **How the checker gets your requests: Import once, Export before each check** (no copy-paste).
> 1. **Once, at the start of the lab**, in the Console
>    (**<http://localhost:5601/app/dev_tools#/console>**): **Import requests** (top right) > `student/console_start.txt`
>    > *Import and replace*. The editor now shows one `### 2.1a`, `### 2.1b`, … header per step (they are comments
>    for the Console). Do not import it again later: Import replaces everything in the editor.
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
  requests, step by step: `✓` or `✗` with a one-line hint, then a progress line such as
  `Episode 2: 6 / 8 steps done (75%)`. It compares your results (hit counts, first documents, aggregation values) with
  reference values computed on the lab dataset. It is **read-only**: it never changes your cluster.
- **`student/ANSWERS.md`**: the explained answer of every question (`1.1` … `Q5`, `W`, `6.4`), folded. Open one
  **after** you tried: a wrong guess you correct teaches more than an answer you read first. Nothing here is graded.
- **Stuck because an earlier episode is not finished?** `python student/catchup.py 4` (the episode you want to start)
  rebuilds what it needs with the reference solution. It only rebuilds the episodes whose checks fail and asks
  before replacing anything.

---

## Episode 1: analysis and mapping (25 min)

Elasticsearch does not search your text; it searches the **tokens** an *analyzer* made from it, at index time *and*
at query time. The mapping decides which analyzer each field gets.

**1.1** Run both requests. Before running, write down the tokens you expect.
```text
POST _analyze
{ "analyzer": "standard", "text": "The 2 quick foxes are jumping" }

POST _analyze
{ "analyzer": "english", "text": "The 2 quick foxes are jumping" }
```
Then try the `french` analyzer on `"Les vélos électriques de la station République"`.

> Check: standard → `[the, 2, quick, foxes, are, jumping]`; english → `[2, quick, fox, jump]`.
> **The standard analyzer does NOT stem and does not remove stop words** (some slides say otherwise: they are wrong).
> Stemming comes from a language analyzer (`english`, `french`…) or a `stemmer` filter that you choose.

**1.2 The accent trap.** Analyze `"Richard Lenoir - Republique / Molière - République"` with `standard`. Are
`republique` and `république` the same token? Now build an analyzer on the fly:
`{ "tokenizer": "standard", "filter": ["elision", "lowercase", "asciifolding"], "text": "Gare de l'Est - Molière - République" }`.
What did `elision` and `asciifolding` do?

**1.3 Write the mapping** of the station catalogue `velib-stations`. Requirements:
- 1 shard, 0 replicas (single node: a replica could never be allocated, the index would stay *yellow*);
- a custom analyzer `name_folded` = standard tokenizer + French elision (`l'`, `d'`, `qu'`…) + lowercase + asciifolding;
- `name` is analysed with `name_folded`, with two sub-fields: `name.std` (standard analyzer, to compare) and
  `name.keyword` (`keyword`, for sorting, exact match and aggregations);
- `station_id`, `station_code`, `rental_methods`: `keyword` (identifiers are never analysed, even if they look like numbers);
  `capacity`: `integer`; `location`: `geo_point`;
- `"dynamic": "strict"`: a document with an unknown field is refused.

Skeleton (fill the `…`):
```text
PUT velib-stations
{
  "settings": {
    "number_of_shards": 1, "number_of_replicas": 0,
    "analysis": {
      "filter":   { "fr_elision": { "type": "elision", "articles_case": true, "articles": ["l","d","j","m","n","s","t","c","qu"] } },
      "analyzer": { "name_folded": { "type": "custom", "tokenizer": "…", "filter": [ … ] } }
    }
  },
  "mappings": { "dynamic": "strict", "properties": { … } }
}
```

**1.4** Compare `POST velib-stations/_analyze` with `"field": "name"` and then `"field": "name.std"` on
`"Gare de l'Est - Faubourg-Saint-Martin"`.

**1.5 Load the data** (terminal):
```bash
python student/load_data.py stations
```
> Check: `1526 sent -> {201: 1526}` and `GET velib-stations/_count` → `1526`.

**1.6** Try to index `{ "station_id": "x", "name": "Test", "colour": "green" }` with `POST velib-stations/_doc`.
> Check: HTTP 400 `strict_dynamic_mapping_exception`. Good: a typo in a producer will not silently create a field.

**Q1.** Why is `station_id` a `keyword` and not an `integer`? Give two reasons.

> **Check your episode:** `python student/check.py 1` → `Episode 1: 4 / 4 steps done (100%)`.
> Questions 1.1, 1.2, 1.4, 1.6 and Q1: compare with `student/ANSWERS.md`.

---

## Episode 2: Query DSL (30 min)

From now on, write each request that answers a step under its header in the Console (`### 2.1a`, `### 2.1b`, …;
imported from `student/console_start.txt`), then **Export requests** before `check.py`: the checker runs your request
and compares your result with the reference.

**2.1** Search `republique` (no accent) in `name.std` (**2.1a**), then in `name` (**2.1b**). How many hits each? Why?
> Check: 2 hits on `name.std` (only the names written without an accent), 23 on `name`.

**2.2** `GET velib-stations/_search?q=name:gare` is *URI search* (Lucene syntax in the URL). Write the same question
in the Query DSL (JSON body, `match`). Same total?
> Check: 65 stations, both ways. Use the JSON form in code: it is composable and has no escaping trouble.

**2.3** Stations whose name contains *gare* **and** that have at least 40 docks, biggest first. Put the text condition
in `must` and the number condition in `filter`. What is the difference for the score and for the cache?
> Check: 24 hits; first: `Gare d'Austerlitz - Pont Charles de Gaulle`.

**2.4 The classic trap.** Run `term` on `name` with `"Gare du Nord - La Chapelle"` (**2.4a**), then on `name.keyword` (**2.4b**).
> Check: 0 hits, then 1. `term` does not analyse its input, but `name` was analysed at index time.

**2.5 Geo.** The 5 stations closest to Notre-Dame (48.8530, 2.3499) within 500 m, nearest first, with the distance
in metres (`geo_distance` filter + `_geo_distance` sort).
> Check: 13 stations within 500 m; first `Arcole - Notre-Dame` (~105 m).

**2.6** `GET velib-stations/_explain/1063984816` with a `match` on `"gare nord"`. Find the three ingredients of
BM25 in the explanation (term frequency, inverse document frequency, field length).

**Q2.** `from` + `size` cannot go beyond 10 000 hits. How do you page through all the stations? (Hint: `search_after`.)

> **Check your episode:** `python student/check.py 2` → `Episode 2: 8 / 8 steps done (100%)`.

---

## Episode 3: ingest pipeline, enrich, data stream, ILM (40 min)

The raw feed is messy: Unix timestamps, integers 0/1 for booleans, a nested `num_bikes_available_types`, duplicate
camelCase fields, unknown stations, negative values. We clean it **inside Elasticsearch** with an *ingest pipeline*,
so every producer (this script, a Kafka connector, Airflow…) gets the same cleaning.

Order matters: **reference index → enrich policy → pipeline → ILM policy → index template → load.**
The full solution is long, so write it in this order and test each piece.

**3.1 Reference data.** Create `velib-station-ref` (1 shard, 0 replicas, strict) with `station_id` (keyword),
`station_code` (keyword), `name` (text + `.keyword`), `location` (geo_point), `capacity` (integer),
`rental_methods` (keyword). Load it: `python student/load_data.py station-ref` (198 documents).

**3.2 Enrich policy** `velib-station-ref-policy`: type `match` on `station_id`, enrich fields `name`, `location`,
`capacity`. Then `POST _enrich/policy/velib-station-ref-policy/_execute`.
*An enrich policy is immutable and the pipeline reads a frozen copy of the index. If the reference data changes,
re-execute the policy.*

**3.3 The pipeline** `velib-status-clean`. Processors, in this order:
1. `date`: `poll_ts` (format `UNIX`) → `@timestamp`; same for `last_reported` (in place, `ignore_failure`);
2. `convert` `station_id` to string; `rename` `stationCode` → `station_code` (`ignore_missing`);
3. `remove` the duplicates `numBikesAvailable`, `numDocksAvailable`, `station_opening_hours`, `poll_ts`;
4. `script` (given below): flattens the bike types and turns 0/1 into booleans;
5. `enrich` with your policy, `field: station_id`, `target_field: station`, `ignore_missing: true`;
6. `script` (write it!): set `quality_flags` (a list) with `negative_value` if `num_bikes_available < 0`,
   `unknown_station` if `ctx.station == null`, otherwise `over_capacity` if bikes > `ctx.station.capacity`;
   set `fill_rate = bikes / (bikes + docks)` (as a double!) when it makes sense; `is_valid` = no flag.
7. pipeline-level `on_failure`: `set` `error.message` to `{{ _ingest.on_failure_message }}`.

```text
{ "script": { "description": "flatten num_bikes_available_types, GBFS 0/1 integers -> booleans",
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
  """ } }
```

**3.4 Test before loading 114 000 documents:** `POST _ingest/pipeline/velib-status-clean/_simulate` with two
documents: a normal record of station `1063984816` (5 bikes, 12 docks) and a broken one for station `102343591` with
`num_bikes_available: -1`. Copy a real record from the zip if you prefer.
> Check: doc 1 has `@timestamp`, `bikes_mechanical`/`bikes_ebike`, `is_renting: true`, `station.name`,
> `fill_rate ≈ 0.294`, `is_valid: true`. Doc 2 has `quality_flags: ["negative_value", "unknown_station"]`.

**3.5 ILM policy** `velib-status-ilm`: hot phase with `rollover` (`max_age` 7d, `max_primary_shard_size` 10gb),
delete phase at `min_age` 90d. Question: from which moment is the 90 days counted?

**3.6 Index template** `velib-status` for `velib-status*`: `"data_stream": {}`, priority 500, 1 shard / 0 replica,
`index.lifecycle.name`, `index.default_pipeline: velib-status-clean`, and a **strict** mapping of the *cleaned*
document (`@timestamp` date, `station_id` keyword, the counts integer, the three booleans, `fill_rate` float,
`quality_flags` keyword, `is_valid` boolean, `poll_file` keyword, `station.{station_id, name, location, capacity}`,
`error.message` text). If you forget a field, the load will tell you (strict).

**3.7 Load** (terminal, a few seconds):
```bash
python student/load_data.py status
```
> Check: `570 polls read, 114000 documents sent` / `created (201): 111600  duplicates refused (409): 2400` /
> `unreadable files skipped: 2` / `count in velib-status = 111600`.
> The 2 400 refusals are **on purpose**: the replay contains polls whose content was sent twice. Each document has
> the id `<station_id>-<poll_ts>` and is sent with `op_type: create`, so a duplicate is refused instead of counted
> twice (idempotent ingestion). The 2 corrupt JSON files are the same ones the PySpark lab finds.

Run the script a second time. What happens? Then explore:
`GET _data_stream/velib-status`, `GET .ds-velib-status-*/_ilm/explain`, and one document of station `1063984816`.

**Q3.** Data stream vs a plain index: name two operations that a data stream forbids or changes, and why that
is right for logs and metrics.

> **Check your episode:** `python student/check.py 3` → `Episode 3: 8 / 8 steps done (100%)` (the checker runs
> your pipeline on the two test records of 3.4 itself, with `_simulate`: nothing is written).

---

## Episode 4: aggregations and ES|QL (40 min)

`size: 0` = "I only want the aggregations, no hits".

**4.1 Data quality.** Count the records per `quality_flags` value and per `is_valid`.
> Check: `unknown_station` 1 116, `negative_value` 18, `over_capacity` 14; valid 110 452 / invalid 1 148.
> These are the same numbers as the PySpark lab's `_truth.json`.

**4.2 Fill rate per hour** on Monday 16 Nov (Paris time), valid records of renting stations: `date_histogram`
(`calendar_interval: 1h`, `time_zone: Europe/Paris`) with an `avg` of `fill_rate` inside.
> Check: 00:00 → 0.403 … 10:00 → 0.448. Without `time_zone` the buckets are UTC (Paris = UTC+1 in November).

**4.3 Top 5 stations most often empty** (share of polls with 0 bikes, valid records of renting stations).
Hint: `terms` on `station.name.keyword` → sub-aggregations `filter` (0 bikes) + `bucket_script` (share) +
`bucket_sort`. Try first to sort with `"order": { "empty_share": "desc" }` in `terms`: what does Elasticsearch say?
> Check: Victor Cousin - Cujas 0.229, Édouard Vaillant - Place Jean Jaurès 0.192, then Mornay - Sully and
> Mairie du 12ème 0.188.

**4.4** `percentiles` (5, 50, 95) of `fill_rate` and the `cardinality` of `station_id` on valid records.
> Check: ≈ 0.003–0.008 / 0.429 / 0.955, and 198 stations (percentiles are estimates: the 5th moves between runs). Note: `cardinality` is an *estimate* (HyperLogLog++), exact here
> because the count is small.

**4.5 ES|QL**, the piped query language (Discover <http://localhost:5601/app/discover>, then *Query in ES|QL* in the
toolbar, or `POST _query?format=txt` in the Console):
```text
POST _query?format=txt
{ "query": """
    FROM velib-status
    | STATS records = COUNT(*) BY quality_flags
    | SORT records DESC
""" }
```
1. **4.5a** Rewrite 4.3 in ES|QL (`WHERE`, `EVAL empty = CASE(num_bikes_available == 0, 1, 0)`, `STATS … BY`, `EVAL`, `SORT`, `LIMIT`).
   Compute the share as `empty_polls / polls` first: why is it 0 everywhere? Fix it with `TO_DOUBLE`.
2. **4.5b** Hour of the day (Paris) with the highest share of empty stations: `DATE_EXTRACT("hour_of_day", @timestamp)` and the
   request parameter `"time_zone": "Europe/Paris"`.
   > Check: 09:00 (0.1019), 10:00 (0.0902), 21:00 (0.0842): the morning commute empties the stations.
3. **4.5c LOOKUP JOIN.** The `unknown_station` records have no name. Create `velib-station-lookup` with
   `"index.mode": "lookup"` (and 0 replicas), `_reindex` `station_id`, `name`, `capacity` from `velib-stations` into it, then
   `… | STATS records = COUNT(*) BY station_id | LOOKUP JOIN velib-station-lookup ON station_id`.
   > Check: 2 stations (558 records each): Hôtel de ville de Fontenay-sous-Bois and Louis Pasteur - Albert Petit.
   > They exist in today's catalogue but not in the reference file of the replay: the reference was stale.

**Q4.** Query DSL aggregations or ES|QL: which one would you put in a Python job, which one in a notebook?
What can't ES|QL do here that the enrich pipeline did?

> **Check your episode:** `python student/check.py 4` → `Episode 4: 8 / 8 steps done (100%)`.

---

## Episode 5: Kibana dashboard (35 min)

**5.1 By hand.** Data views (<http://localhost:5601/app/management/kibana/dataViews>) > *Create data view*:
name and index pattern `velib-status`, time field `@timestamp`.
Discover (<http://localhost:5601/app/discover>): set the time range to **16 Nov 2026 00:00 → 18 Nov 2026 00:00** (the replay is in the past: with the
default "Last 15 minutes" you see nothing). Then Dashboards (<http://localhost:5601/app/dashboards>) > *Create
dashboard* > *Create visualization* (**Lens**): the average `fill_rate` over time. Add a filter `is_valid : true`.
**Save** the dashboard (any name): the checker looks for a dashboard of your own.

**5.2 Import the shipped dashboard** (saved objects exported as NDJSON, the format Kibana uses to move dashboards
between environments):
```bash
python tools/kibana_dashboard.py check
```
or Saved objects (<http://localhost:5601/app/management/kibana/objects>) > *Import* > `kibana/velib-dashboard.ndjson`.
> Check: `"successCount": 6` (1 data view, 4 Lens, 1 dashboard) and `CHECK OK`. Open *Vélib' network - ELK lab 2027*:
> records (110 452 valid), fill rate over time, top 10 empty stations, quality flags. It should look like
> `kibana/dashboard-preview.png`.

**5.3** Edit one panel of the imported dashboard (e.g. split the fill-rate line by `bikes_ebike > 0`, or add a map of
`station.location`), **save the dashboard**, then export it again (Saved objects > select it > *Export*, *include
related objects*). Open the NDJSON: what links the
dashboard to its panels and the panels to the data view?

**Q5.** Why ship a dashboard as NDJSON in Git rather than "build it again by clicking" for each environment?

> **Check your episode:** `python student/check.py 5` → `Episode 5: 4 / 4 steps done (100%)`.

---

## Wrap-up (10 min)

**W.** For your **project**: which fields of your data are `text`, which are `keyword`? Which cleaning belongs in an ingest
pipeline and which in Spark/Airflow? Which 3 panels would your dashboard need?

Stop the stack when you are done: `cd compose && docker compose down` (data kept) or `docker compose down -v` (reset).

---

## Episode 6 (stretch): full-text search on maintenance tickets

`data/tickets.json` = 64 **synthetic** maintenance tickets (English and French). One text, three analyses:
1. **6.1** mapping `velib-tickets`: `title` and `body` `copy_to` a field `text` (standard) with sub-fields `text.en`
   (`english`) and `text.fr` (`french`); `ticket_id`, `station_id`, `lang`, `category` keyword; `created_at` date.
   Load: `python student/load_data.py tickets` (64 documents).
2. **6.2** `"batteries drained"` on `text` (**6.2a**) then on `text.en` (**6.2b**). > Check: 0 hits vs 4 (T013, T046, T003 and… T019, a French one!).
   Use `_analyze` with `"field": "text.en"` on "batteries" and on "batterie" to see why (stemmers are rules, not dictionaries).
3. **6.3** `"vélos bloqués"` with `"operator": "and"` on `text` (**6.3a**) then `text.fr` (**6.3b**). > Check: 0 vs 2 (T040, T002).
4. **6.4** One `multi_match` (`most_fields`) over the three fields, a `filter` on a station, `highlight` on `"payment refused"`,
   then a `terms` aggregation on `category` in the **same** request (search + facets).

> **Check your episode:** `python student/check.py 6` → `Episode 6: 6 / 6 steps done (100%)`.

This episode is the starting point of the advanced lab (semantic search: what if the words do not match at all?).

---
*Explained answers: `student/ANSWERS.md` (open after you tried). Progress: `python student/check.py`. The teacher
has the solution files and the real output of every request.*
