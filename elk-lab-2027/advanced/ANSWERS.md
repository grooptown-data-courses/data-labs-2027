# ELK lab, advanced: answers (open only after you tried)

One answer per question of `LAB-ADVANCED.md`, same ids (`0.1` … `A.6`, `B.1` … `B.4`, `C.1` … `C.7`, `D`). Click a
line to open it. **Try first**, run `python student/check.py --advanced`, then compare. Nothing here is graded.
Measured values come from the reference runs on Elasticsearch 9.5.7 (2026-11-25 to 2026-11-28, and Part C again on
2026-12-06). Where a point was not tested by the teacher, the answer says so.

## Part 0: fast track

<details><summary>0.1: which analyzer for a corpus that mixes English and French?</summary>
<!-- answer: written -->

None of them alone. One analyzer per language is wrong for the other language (Episode 6: the English stemmer
"understands" `batterie` by luck, the standard analyzer misses `vélos` vs `vélo`). Two good designs:
- **one field, several analyses** (`text` standard + `text.en` english + `text.fr` french) and a `multi_match` over the
  three: cheap and robust when you do not know the language of the query (used in this lab);
- **one field per language** (`body_en`, `body_fr`) filled by a language detection step at ingest (the `inference`
  processor with a language identification model, or the producer), when the language is reliable.
Semantic search (Part A) adds a third answer: a multilingual model matches meaning across languages.
</details>

<details><summary>0.2: the ingestion path</summary>
<!-- answer: written -->

Nothing to answer in writing here: read the reasoning, then be ready to defend **your** path in the project with the
same three questions: who owns the producer, where does the cleaning live so that every producer gets it, and how is a
replay made idempotent (deterministic `_id` + `op_type: create`).
</details>

<details><summary>0.3: why is <code>velib-status</code> append-only, and what does a rollover do to an aggregation's cost?</summary>

```bash
python student/catchup.py 6 --yes
```
```text
GET _data_stream/velib-status

GET .ds-velib-status-*/_ilm/explain
```

- **Append-only** because a data stream accepts only `op_type: create`: each record is an immutable event at a point in
  time (`@timestamp` is mandatory). You never update a poll; a correction is a new event. This is what makes the
  idempotent replay (409 on duplicates) and cheap retention (delete whole backing indices) possible.
- **Rollover**: the stream becomes several backing indices, each covering a time range. A query or aggregation on a
  time range only touches the indices whose range overlaps it; the older ones are skipped (cheap "can match" phase),
  and closed periods can be force-merged or moved to cheaper storage. A query over *all* time still reads every
  backing index: more indices = more shards to visit, so do not roll over too often.
</details>

## Part A: semantic and hybrid search

<details><summary>A.1: the endpoints the cluster already knows</summary>

```text
GET _inference
```

`GET _inference` lists **preconfigured** endpoints (ELSER, multilingual E5, a reranker), with their `model_id`. They are
definitions only: no model is downloaded or deployed until one is used. That is why the first call of A.2 takes a few
minutes.
</details>

<details><summary>A.2: why your own fixed-size endpoint, and why does the model need three times its file size?</summary>

```text
PUT _inference/text_embedding/lab-e5-small?timeout=300s
{ "service": "elasticsearch",
  "service_settings": { "model_id": ".multilingual-e5-small", "num_allocations": 1, "num_threads": 1 } }

GET _ml/trained_models/_stats

POST _inference/text_embedding/lab-e5-small
{ "input": "bike will not unlock from the dock" }
```
- The preconfigured endpoint uses **adaptive allocations from 0 to 32**: it can scale to zero when idle (the next query
  waits for a cold start) and up beyond the memory of a laptop. A fixed size gives a **predictable** latency and cost:
  in production you size a model like any other service.
- `_ml/trained_models/_stats`: `model_size_bytes` ≈ **470 MB** (470 097 544), `required_native_memory_bytes` ≈
  **1.5 GB** (1 497 914 672). The process needs the weights **plus** the inference runtime, the working memory of each
  thread and a safety margin; Elasticsearch reserves that amount before deploying. Some error messages print only the
  file size (~478 MB): trust the stats.
- The embedding call returns **384** floats: the dimension of this model.
</details>

<details><summary>A.3: where are the vectors stored, and why not in <code>_source</code>?</summary>

```text
PUT velib-tickets-sem
{
  "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "ticket_id":  { "type": "keyword" },
      "created_at": { "type": "date" },
      "station_id": { "type": "keyword" },
      "lang":       { "type": "keyword" },
      "category":   { "type": "keyword" },
      "title": { "type": "text", "copy_to": ["text", "text_semantic"] },
      "body":  { "type": "text", "copy_to": ["text", "text_semantic"] },
      "text":  { "type": "text",
                 "fields": { "en": { "type": "text", "analyzer": "english" },
                             "fr": { "type": "text", "analyzer": "french" } } },
      "text_semantic": { "type": "semantic_text", "inference_id": "lab-e5-small" }
    }
  }
}
```
Then (PUT first, then load) `python student/load_data.py tickets --index velib-tickets-sem`, and:
```text
GET velib-tickets-sem/_mapping/field/text_semantic

GET velib-tickets-sem/_search
{ "size": 1, "query": { "ids": { "values": ["T001"] } }, "fields": [ "_inference_fields" ], "_source": false }
```
`GET velib-tickets-sem/_mapping/field/text_semantic` shows the model settings filled in at the first document
(384 dimensions, cosine). The **chunks and their embeddings** are stored in the hidden metadata field
**`_inference_fields`**, indexed as dense vectors; you see them only if you ask (`"fields": ["_inference_fields"]`).
They are kept out of `_source` by default because 384 floats per chunk would multiply the size of every document you
read back, and nobody needs them in a search result.
</details>

<details><summary>A.4: BM25, semantic, RRF on "vélo bloqué à la borne": what do the semantic extras have in common?</summary>

```text
### A.4a  BM25
GET velib-tickets-sem/_search
{ "query": { "multi_match": { "query": "vélo bloqué à la borne", "fields": ["text", "text.en", "text.fr"] } },
  "size": 6, "_source": ["title"] }

### A.4b  semantic
GET velib-tickets-sem/_search
{ "query": { "semantic": { "field": "text_semantic", "query": "vélo bloqué à la borne" } },
  "size": 6, "_source": ["title"] }

### A.4c  RRF of the two
GET velib-tickets-sem/_search
{
  "retriever": { "rrf": {
    "retrievers": [
      { "standard": { "query": { "multi_match": { "query": "vélo bloqué à la borne", "fields": ["text", "text.en", "text.fr"] } } } },
      { "standard": { "query": { "semantic": { "field": "text_semantic", "query": "vélo bloqué à la borne" } } } }
    ],
    "rank_window_size": 50, "rank_constant": 60
  } },
  "size": 6, "_source": ["title"]
}
```

Top 3: BM25 **T012, T002, T035** · semantic **T012, T056, T042** · RRF **T012, T056, T002**.
Semantic found T056 ("Borne qui ne libère pas le vélo"), which shares almost no word with the query: that is the point
of dense vectors. But the rest of the semantic top 6 ("Aucune place libre", "Batterie à plat", "Vélos dégradés",
"Freins inefficaces") are **French tickets about other topics**: a small multilingual model partly encodes the
*language*, so on a French query the French tickets come up whatever their subject. RRF keeps what both lists agree on
and pulls up the good BM25 hit T002.
</details>

<details><summary>A.5: scores 0.935 to 0.921, all close: what does it say about a fixed score threshold?</summary>

```text
POST _query?format=txt
{
  "query": """
    FROM velib-tickets-sem METADATA _score
    | WHERE MATCH(text_semantic, "electric bike battery dead") AND category != "app_issue"
    | KEEP ticket_id, lang, category, title, _score
    | SORT _score DESC
    | LIMIT 5
  """
}
```

Top 5: T003, T033, T036, **T019** (French), T006. The cosine scores of a dense model sit in a **narrow band** and their
absolute value depends on the model and the query, not on how relevant the documents are. A fixed threshold ("keep
score > 0.93") keeps or drops almost everything at random. Use a **number** of results (`k`, `LIMIT`), a reranker, or
a threshold calibrated per model on judged queries (Part B), never a magic constant.
</details>

<details><summary>A.6 (stretch): re-ranking</summary>
<!-- answer: written -->

Not tested by the teacher. The point is the **memory budget**: E5 needs ~1.5 GB, Elastic Rerank ~1.8 GB, and the
advanced profile gives ML models 2 GB, so they do not fit together. Either stop E5 and rerank a BM25 top 50, or read the
teacher's recorded output (slide D2) and write down that you did. Crashing the node is not an answer.
</details>

## Part B: relevance evaluation

<details><summary>B.1: the five metric functions</summary>

```bash
python advanced/eval_relevance.py --self-test        # -> self-test OK
```

```python
def dcg(rels):
    return sum((2 ** r - 1) / math.log2(i + 2) for i, r in enumerate(rels))       # i starts at 0 -> log2(rank + 1)

def ndcg_at_k(ranked_ids, ratings, k):
    gains = [ratings.get(d, 0) for d in ranked_ids[:k]]
    ideal = sorted(ratings.values(), reverse=True)[:k]                           # ALL judged documents
    return dcg(gains) / dcg(ideal) if dcg(ideal) > 0 else 0.0

def recall_at_k(ranked_ids, ratings, k):
    relevant = {d for d, r in ratings.items() if r >= 1}
    return len(relevant & set(ranked_ids[:k])) / len(relevant) if relevant else 0.0

def reciprocal_rank(ranked_ids, ratings, good=2):
    for i, d in enumerate(ranked_ids):
        if ratings.get(d, 0) >= good:
            return 1.0 / (i + 1)
    return 0.0

def client_side_rrf(lists, k=60):
    scores = {}
    for lst in lists:
        for rank, d in enumerate(lst, start=1):
            scores[d] = scores.get(d, 0.0) + 1.0 / (k + rank)
    return [d for d, _ in sorted(scores.items(), key=lambda x: (-x[1], x[0]))]
```
The usual mistakes: `log2(i + 1)` with `i` from 0 (division by log2(1) = 0), an ideal list built from the returned hits
only (then a missed relevant document costs nothing), `rank` from 0 in RRF.
</details>

<details><summary>B.2: the table, and client_rrf = hybrid_rrf</summary>

```bash
python advanced/eval_relevance.py -v
```

| strategy | nDCG@10 | recall@10 | MRR |
|---|---|---|---|
| bm25_standard | 0.5599 | 0.3895 | 0.8750 |
| bm25_multi | 0.6424 | 0.5019 | 0.9167 |
| semantic | 0.7578 | 0.6460 | 0.9167 |
| hybrid_rrf | 0.7241 | 0.5627 | 1.0000 |
| client_rrf | 0.7241 | 0.5627 | 1.0000 |

Your `client_rrf` equals the server's `hybrid_rrf` because it is the same formula, Σ 1 / (60 + rank) with ranks from 1,
on the same two lists: RRF needs no licence, only the two result lists.
</details>

<details><summary>B.2a: what do you ship for a support search box? For an agent that reads the top 10?</summary>
<!-- answer: written -->

- **Support search box**: a person reads the first result or two. MRR measures exactly that, and **hybrid** has MRR 1.0:
  the first good answer is at rank 1 for every query. Ship hybrid.
- **Agent reading the top 10**: the agent reads all ten, so what matters is that the good tickets are **in** the top 10
  (recall@10) and high (nDCG@10): **semantic** scores best on both. Hybrid with a larger `rank_window_size` is a
  reasonable second choice.
- The general rule: choose the metric that matches **how the result is consumed**, then the system.
</details>

<details><summary>B.2b: why does semantic lose Q05 ("cannot return my bike because the station is full")?</summary>

```text
GET velib-tickets-sem/_search
{ "query": { "semantic": { "field": "text_semantic", "query": "cannot return my bike because the station is full" } },
  "size": 10, "_source": ["title", "lang"] }
```

The query is long and its key fact is a precise one ("station full" = no free dock). Its 6 tickets rated 3
are T008, T031, T051 (English) and T017, T042, T062 (French); four more are rated 1 (T018, T035, T044, T027).
The semantic top 10 (9.5.7, multilingual-e5-small, measured 2026-12-06) starts with **T010**, an app ticket about an
*empty* station, then T031, T038 (empty station), T006 (flat tyre), T042, T003 (battery), T001 (bike stuck in the dock),
T036, T016 and T051 last: 3 of the 6 tickets rated 3 and none of the four rated 1, the first one only at rank 2.
The embedding averages the meaning of the whole sentence (bike, station, a problem), so tickets about *other* station
or bike problems come close, and **T008 "No free dock to return the bike"**, the closest in words, is not even in the top 10.
9 of the 10 hits are English: the language effect seen in A.4 works *against* the French tickets here (only T042 makes it).
BM25 multi puts **T031 and T008 at ranks 1 and 2** (exact words `return`, `bike`, `station`, `full`), then T051 at 6,
so it wins (0.583 vs 0.375) although its other hits are noise and it misses the French tickets too.
Dense vectors blur precise words; hybrid search exists for that.
</details>

<details><summary>B.2c: is a 0.03 gap on 12 queries meaningful?</summary>
<!-- answer: written -->

No. The per-query table shows gaps of ±0.2–0.5 between systems on single queries; with 12 queries, a 0.03 difference of
means is well within that noise. You would need:
- **more queries** (dozens to hundreds, ideally sampled from real query logs);
- a **paired** test on the per-query scores (same queries, two systems): paired t-test, Wilcoxon signed-rank, or a
  bootstrap / randomisation test;
- **several judges** and their agreement (e.g. Cohen's kappa), because one judge's grades are themselves noisy. Here the
  judge is not even a person: the grades were written by an AI and checked a second time by AI, so a human pass (two
  people, with their agreement) comes first.
</details>

<details><summary>B.3: why does <code>_rank_eval</code> say nDCG 1.0 for Q06 while your script says 0.587?</summary>

```bash
python advanced/eval_relevance.py --rank-eval
```

`_rank_eval` builds the ideal ranking from the hits the query **returned**. Q06 "flat tyre" returns one hit, T006
(rating 3): the ideal list is just [3], the actual list is [3], nDCG = 1.0. But the French ticket **T022 "Pneu crevé"**
(rating 3 too) was missed. Your script builds the ideal list from **all** judged documents ([3, 3, …]) and gives 0.587:
the miss costs. Recall divides by all judged relevant documents, so `_rank_eval`'s own recall@10 for Q06 says
**0.333**. Rule: report recall@10 first, then nDCG / MRR, and never read an nDCG of 1.0 without its recall.
</details>

<details><summary>B.4: build or buy?</summary>
<!-- answer: written -->

On Basic (tested on 9.5.7) the local inference endpoint, the `semantic` query, the RRF retriever and creating or
executing Agent Builder tools answer HTTP 403. **Build**: compute embeddings outside (Python, a model server), store them
in a `dense_vector` field, query with kNN and fuse with your `client_side_rrf` (kNN on a self-filled `dense_vector` on
Basic was **not tested** by the teacher): more code, a model service to run, upgrade and monitor. **Buy**: a licence or a
cloud subscription gives managed models, RRF, tools and support. A platform team compares licence cost with engineering
time, the number of teams that will use it, lock-in, and who is on call when the model service fails.
</details>

## Part C: tools for agents, over MCP, with least privilege

<details><summary>C.1: which built-in tools would you NOT give to an agent that answers the public?</summary>

```text
GET kbn:/api/agent_builder/tools
```

Anything that runs **arbitrary** queries, reveals the structure of the cluster or acts on it. In the list of 9.5.7
(re-read 2026-12-06): `platform.core.execute_esql` and `platform.core.generate_esql` (any query),
`platform.core.search` and `platform.core.get_document_by_id` (any index the key can read),
`platform.core.list_indices`, `platform.core.index_explorer` and `platform.core.get_index_mapping` (the map of your data),
and the workflow tools (`platform.core.execute_workflow`…: they **do** things). They give the agent the power of the
Console. A public agent gets **curated** tools (C.2) only, on data it may show.
</details>

<details><summary>C.2: the governed tool</summary>

```text
POST kbn:/api/agent_builder/tools
{ "id": "velib.station_emptiness", "type": "esql",
  "description": "Share of 5-minute polls where a Vélib' station had no bike, per station, for stations whose name contains a word. Use it to answer questions like 'is station X often empty?'. Data: replay of 16-17 Nov 2026, valid records of open stations only.",
  "configuration": {
    "query": "FROM velib-status | WHERE is_valid AND is_renting AND station.name.keyword LIKE ?pattern | EVAL empty = CASE(num_bikes_available == 0, 1, 0) | STATS polls = COUNT(*), empty_polls = SUM(empty) BY station.name.keyword | EVAL empty_share = ROUND(TO_DOUBLE(empty_polls) / polls, 3) | SORT empty_share DESC | LIMIT 10",
    "params": { "pattern": { "type": "string", "description": "Wildcard pattern on the station name, e.g. *Bastille* or *Gare*" } } } }
```
The **description** is written for the LLM: it decides when to call the tool from it. The agent fills `pattern` only:
it cannot change the query, the index or the limit.
</details>

<details><summary>C.3: running the tool</summary>

```text
POST kbn:/api/agent_builder/tools/_execute
{ "tool_id": "velib.station_emptiness", "tool_params": { "pattern": "*Gare*" } }
```

`Gare - Aristide Briand` (0.145) first, then `Gare du Nord - Place de Valenciennes` (re-run 2026-12-06). The result
contains the **ES|QL query actually run**, with the parameter substituted (`LIKE "*Gare*"`): the audit trail of what the
agent saw.
</details>

<details><summary>C.4: who should get <code>platform.core.execute_esql</code>?</summary>

```text
POST kbn:/api/agent_builder/tools/_execute
{ "tool_id": "platform.core.execute_esql",
  "tool_params": { "query": "FROM velib-status | STATS n = COUNT(*) BY quality_flags | SORT n DESC" } }
```

It runs any ES|QL query (the request counted the records per quality flag, re-run 2026-12-06): same power as the
Console. Only **trusted internal users and analysts' agents**, with a key whose role limits the indices (C.6), never a
public or customer-facing agent.
</details>

<details><summary>C.5: MCP</summary>

```bash
python advanced/mcp_client.py --query namespace=velib
python advanced/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Bastille*"}'
```

`server: elastic-mcp-server`; with `--query namespace=velib` → `tools/list: 1 tools` (67 without the filter: too many for
an agent to choose well); Bastille - Beaumarchais ≈ 0.102. Over MCP the tool is named `velib_station_emptiness` (dots
become underscores). An MCP client is just `initialize` → `notifications/initialized` → `tools/list` → `tools/call`
over HTTP, with the `Mcp-Session-Id` header and `Accept: application/json, text/event-stream` (the Console does not
send it, hence its HTTP 406). The `namespace` filter worked on 9.5.7 but is not documented: treat it as unstable.
</details>

<details><summary>C.6: least privilege: where is the access decided?</summary>

```text
POST _security/api_key
{ "name": "elk-lab-mcp", "expiration": "7d",
  "role_descriptors": { "velib-agent": {
    "cluster": ["monitor_inference"],
    "indices": [ { "names": ["velib-*"], "privileges": ["read", "view_index_metadata"] } ],
    "applications": [ { "application": "kibana-.kibana", "privileges": ["feature_agentBuilder.read"], "resources": ["*"] } ] } } }
```
Then, with the `encoded` value of the answer (never commit it, never paste it in a chat):
```bash
export ES_API_KEY=<the "encoded" value of the answer above>
python advanced/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Gare*"}'
python advanced/mcp_client.py --tool platform_core_execute_esql --args '{"query": "FROM .kibana | LIMIT 1"}'
```
With this key, `FROM .kibana | LIMIT 1` through the generic ES|QL tool answers **`Unknown index [.kibana]`** (no data), and `GET .kibana/_search`
is HTTP 403 (tested by the teacher). The access is decided in **Elasticsearch**, on the role of the key, whatever the tool
or the Kibana feature: tools shape what is *easy*, roles decide what is *possible*. Never give an agent the `elastic`
superuser, always set an expiration, and keep one key per agent so you can revoke it alone.
</details>

<details><summary>C.7 (stretch): row-level governance</summary>

Not tested by the teacher. A key restricted to the stations of the Gare du Nord (document-level security, trial or
paid licence):
```text
POST _security/api_key
{ "name": "elk-lab-mcp-gare-du-nord", "expiration": "7d",
  "role_descriptors": { "velib-agent-gdn": {
    "cluster": ["monitor_inference"],
    "indices": [ { "names": ["velib-*"], "privileges": ["read", "view_index_metadata"],
                   "query": { "wildcard": { "station.name.keyword": "Gare du Nord*" } } } ],
    "applications": [ { "application": "kibana-.kibana", "privileges": ["feature_agentBuilder.read"], "resources": ["*"] } ] } } }
```
The `query` of the index privilege makes Elasticsearch filter **every** read of that key: the same tool,
called with two keys, returns different rows. Governance lives in the data layer, not in the prompt.
</details>

## Debrief

<details><summary>D: what would you put in production?</summary>
<!-- answer: written -->

No single answer; a good one is **measured and owned**:
- **Retrieval**: the strategy that wins on **your** judged queries with the metric that matches the consumer (B.2a),
  e.g. hybrid for a search box, best recall@10 for an agent; a reranker only if its gain pays for its memory.
- **Cost**: ~1.5 GB of RAM per E5 allocation, more for ELSER or rerankers; idle allocations cost money unless they
  scale to zero (and then the first query is slow): name who pays.
- **Governance**: curated tools with written descriptions, one API key per agent with a narrow role and an expiry,
  the executed query in the audit trail. For the Data Mesh project: another group consumes *your* data product
  through *your* tools and *your* roles.
</details>
