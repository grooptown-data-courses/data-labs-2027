# ELK lab 2027, advanced level: from search engine to governed context for AI agents

**Level:** advanced (Telecom Paris, 6th year). **Duration:** 3 h. **Stack:** Elasticsearch + Kibana 9.5.7, **trial
licence**, local Docker with the **advanced memory profile** (or an Elastic Cloud trial: see `../SETUP.md`).
**Before the session**, from the lab root (the folder that contains `compose/` and `tools/`):
Python **3.10 or newer** first (`python3 --version`, step 1 of `../SETUP.md`), then `python compose/make_env.py --advanced`, then `docker compose -f compose/docker-compose.yml up -d` (the compose file
and its `.env` live in `compose/`; `cd compose && docker compose up -d && cd ..` is equivalent), then
`python tools/check_env.py --advanced` must print `READY`. Docker Desktop needs **≥ 6 GB** (8 GB recommended).

Everything runs **on your machine**: the embedding model is an open model executed *inside* Elasticsearch. No API key
and no paid service; no LLM is needed.

Requests go in **Kibana Dev Tools**: <http://localhost:5601/app/dev_tools#/console> (user `elastic`, password in
`compose/.env`; another port if you changed it: `python tools/check_env.py` prints your links). Part C also uses
Agent Builder (<http://localhost:5601/app/agent_builder/tools>) and API keys
(<http://localhost:5601/app/management/security/api_keys>).

**How each step is written.** As in the core lab: the **goal** (what we want and why), the **new words** (defined
before they are used), **what to do** (with the request skeleton when the syntax is new: replace each `___`), and
**what you should see**.

**How you know you are right.** Write the requests of A.4 and A.5 under their `###` headers in the Console
(imported from `student/console_start.txt`, see "How you know you are right" in `student/LAB.md`), click
**Export requests** (or paste them into `student/my_queries.es`), then run `python student/check.py --advanced` (or
`A`, `B`, `C`): ✓ / ✗ per step with a hint, then the counts and the verdict, e.g.
`Part A: 6 steps · checks: 4 right, 1 wrong, 1 empty` / `Part A: 67% right · ✗ not done yet: …`. It is read-only.
The explained answers of every question (`0.1` … `D`), each with its full request, are in `advanced/ANSWERS.md`,
folded: open them after you tried.

| Time | Part | Question it answers |
|---|---|---|
| 0:00–0:35 | 0. Fast track of the core lab | mapping, pipeline, data stream, ES\|QL: the minimum to have data |
| 0:35–1:25 | A. Semantic and hybrid search | what if the user's words are not in the document? (and not in its language?) |
| 1:25–2:10 | B. Relevance evaluation (recall@10, nDCG: normalised discounted cumulative gain, MRR) | "it looks better" is not an argument: measure it, and know your metric |
| 2:10–2:50 | C. Agent Builder tools + MCP (Model Context Protocol) + least privilege | how do agents get **governed** access to enterprise data? |
| 2:50–3:00 | Debrief | ingestion path, costs, what you would put in production |

The thread: **the context layer for agents**. An agent is only as good as the context it retrieves (part A), you must
be able to prove the retrieval is good (part B), and the access must be narrow, typed and auditable (part C).

---

## Part 0: fast track (35 min)

**The idea of this part.** You do not write the core lab again: one script replays all its solutions (it creates the
indices, the pipeline and the data stream, loads the data and imports the dashboard; 8 s on the teacher's machine).
Then you **read** the solution files `solutions/01…06` and answer three questions.
```bash
python tools/verify_lab.py          # PASS 01_analysis_mapping … PASS 06_tickets_text, ALL PASSED
```

**0.1 Analyzers for a mixed-language corpus.**
- *Goal:* choose how to analyse a text field when the documents (and the queries) mix English and French.
- *New words:* **analyzer** = turns a text into tokens; the `standard` one only splits and lower-cases (it does **not**
  stem: `foxes` stays `foxes`); `english` / `french` also drop stop words and stem (`foxes` → `fox`).
- *Do:* read `solutions/06_tickets_text.es` (one field, three analyses: `text`, `text.en`, `text.fr`).
- *You should see:* one design that works whatever the language of the query. Question: **in a corpus mixing English
  and French, which analyzer do you put on the text field?**

**0.2 The ingestion path (decided for this lab: read the reasoning, you will defend yours in the project).**
- *Goal:* understand why the lab loads data with a Python client and cleans it inside Elasticsearch, and when another
  path would be better.
- *New words:* **ingest pipeline** = processors run by Elasticsearch on each document before storing it;
  **`index.default_pipeline`** = the pipeline every write goes through; **idempotent** = loading twice gives the same
  result (deterministic `_id` + `op_type: create`: a duplicate is refused with 409).
- *Do:* read `solutions/03_pipeline_datastream.es` and this table. We load with the official Python client
  (`helpers.streaming_bulk`) and clean **server-side** (2 400 duplicates refused, 111 600 created); the pipeline is
  tested with `_simulate` before loading.

  | Path | When it is the right choice | Why not here |
  |---|---|---|
  | Client bulk + ingest pipeline (**chosen**) | you own the producer (Spark, Airflow, a service), data already in files/Kafka | — |
  | Elastic Agent + Fleet integration | logs/metrics of hosts and well-known products (nginx, k8s, cloud audit logs): 400+ ready integrations | the Vélib' feed has no integration, Fleet adds a server to run |
  | Logstash | heavy transformations, many outputs, on-prem pipelines already running Logstash | one more JVM; ingest pipelines cover our cleaning |
  | Kafka Connect Elasticsearch sink | the data is already in Kafka (see the Kafka lab) | same pipeline could be the sink's target: a good project extension |
- *You should see:* three questions you can answer for your project: who owns the producer, where does the cleaning
  live, how is a replay made idempotent.

**0.3 Data stream and lifecycle.**
- *Goal:* understand what the data stream `velib-status` changes compared with a plain index.
- *New words:* **data stream** = one name in front of hidden, time-ordered **backing indices**, append-only, for time
  series; **ILM** (index lifecycle management) = rules that **roll over** to a new backing index (by age or size) and
  delete old ones.
- *Do:* `GET _data_stream/velib-status` and `GET .ds-velib-status-*/_ilm/explain`.
- *You should see:* one backing index `.ds-velib-status-<date>-000001`, the template `velib-status`, the ILM policy
  `velib-status-ilm`, phase `hot`. Questions: **why is `velib-status` append-only, and what does a rollover do to an
  aggregation's cost?**

---

## Part A: semantic and hybrid search (50 min)

**The idea of this part.** BM25 finds documents that share **words** with the query. A user who types "vélo bloqué à
la borne" may need a ticket titled "Borne qui ne libère pas le vélo". **Semantic search** compares meanings instead:
a model turns each text into a vector of numbers (an **embedding**), and close meanings give close vectors. You use
the 64 synthetic maintenance tickets (39 English, 25 French). `solutions/A1_semantic_hybrid.es` is the reference:
try first, then compare.

**A.1 What does the cluster already know?**
- *Goal:* see that Elasticsearch ships ready-made model definitions, but nothing is running yet.
- *New words:* **inference endpoint** = a named way to call a model (embedding, reranking…) from Elasticsearch.
- *Do:* `GET _inference`.
- *You should see:* preconfigured endpoints (ELSER, multilingual E5, a reranker) with their `model_id`. **Nothing is
  deployed yet**: the first call of A.2 downloads the model.

**A.2 Your own inference endpoint.**
- *Goal:* run the multilingual embedding model `.multilingual-e5-small` (open weights, 384 dimensions) on your laptop,
  with a **fixed** size so its memory and latency are predictable.
- *New words:* **allocation** = one copy of the model in memory; **thread** = CPU threads per allocation; **adaptive
  allocations** = the cluster adds or removes allocations by itself (down to 0 when idle).
- *Do:*
  ```text
  PUT _inference/text_embedding/lab-e5-small?timeout=300s
  { "service": "elasticsearch",
    "service_settings": { "model_id": "___", "num_allocations": ___, "num_threads": ___ } }
  ```
  (model `.multilingual-e5-small`, 1 allocation × 1 thread; the first call downloads ~470 MB and deploys the model).
  Then `GET _ml/trained_models/_stats` and
  `POST _inference/text_embedding/lab-e5-small` with `{"input": "bike will not unlock from the dock"}`.
- *You should see:* the endpoint answer; in the stats `model_size_bytes` ≈ 470 MB and `required_native_memory_bytes`
  ≈ 1.5 GB; the embedding call returns a list of **384** floats. Questions: **why not the preconfigured
  `.multilingual-e5-small-elasticsearch` endpoint?** (look at its `adaptive_allocations` in `GET _inference`: min 0,
  max 32) and **why does the model need three times its file size?** (Some error messages print only ~478 MB: trust
  the stats.)

**A.3 An index where every ticket gets its vectors at ingest.**
- *Goal:* the tickets index of Episode 6, plus one field that stores embeddings, filled automatically when a ticket
  is loaded.
- *New words:* **`semantic_text`** = a field type that cuts the text into chunks, calls the inference endpoint and
  stores the vectors for you; **`copy_to`** = also send this field's value to another field.
- *Do:* `PUT velib-tickets-sem` = the Episode 6 mapping (`text`, `text.en`, `text.fr`), **plus**
  `"text_semantic": { "type": "semantic_text", "inference_id": "lab-e5-small" }`, with `title` and `body` copied to
  both: `"copy_to": ["text", "text_semantic"]`. **PUT first, then load:**
  `python student/load_data.py tickets --index velib-tickets-sem` (64 documents, embedded at ingest time; the loader
  refuses if the index does not exist yet). Then `GET velib-tickets-sem/_mapping/field/text_semantic`, and one ticket
  with `"fields": ["_inference_fields"]`.
- *You should see:* `tickets: 64 sent -> {201: 64}`; the mapping now shows the model settings (384 dimensions).
  Question: **where are the vectors stored, and why are they not in `_source` by default?**

**A.4 One French question, three searches** (`"vélo bloqué à la borne"`, "bike stuck at the dock").
- *Goal:* compare keyword search, semantic search and their fusion on the same question.
- *New words:* **`semantic` query** = searches a `semantic_text` field by meaning; **retriever** = a search step that
  returns a ranked list; **RRF** (reciprocal rank fusion) = merges several ranked lists: each document scores
  Σ 1 / (`rank_constant` + its rank in each list).
- *Do:* **(A.4a)** BM25: `multi_match` on `text`, `text.en`, `text.fr`; **(A.4b)** `{ "semantic": { "field":
  "text_semantic", "query": "vélo bloqué à la borne" } }`; **(A.4c)** the RRF retriever of the two:
  ```text
  GET velib-tickets-sem/_search
  { "retriever": { "rrf": {
      "retrievers": [ { "standard": { "query": ___ } }, { "standard": { "query": ___ } } ],
      "rank_window_size": 50, "rank_constant": 60 } },
    "size": 6, "_source": ["title"] }
  ```
- *You should see (top 3):* BM25 T012, T002, T035 · semantic T012, T056 ("Borne qui ne libère pas le vélo"), T042 ·
  RRF T012, T056, T002. Semantic found T056, which shares almost no word with the question. But look at the rest of
  the semantic top 6: "Aucune place libre", "Batterie à plat", "Vélos dégradés", "Freins inefficaces". **What do they
  have in common?** (Answer: they are French. A small multilingual model partly encodes the *language*, and on a
  French query the French tickets win whatever their topic. Keep this in mind for part B.)

**A.5 Semantic search in ES|QL.**
- *Goal:* the same semantic search in the piped query language, with a normal filter next to it.
- *New words:* **`MATCH(field, "text")`** in ES|QL = full-text or semantic match, depending on the field type;
  **`METADATA _score`** = makes the relevance score a column.
- *Do:*
  ```text
  POST _query?format=txt
  { "query": """
      FROM velib-tickets-sem METADATA _score
      | WHERE MATCH(text_semantic, "electric bike battery dead") AND category != "app_issue"
      | KEEP ticket_id, lang, category, title, _score
      | SORT _score DESC
      | LIMIT 5
  """ }
  ```
- *You should see:* T003, T033, T036, T019 (French!), T006, with scores from 0.935 down to 0.921, all close together.
  Question: **what does that tell you about using a fixed score threshold with dense vectors?**

**Stretch A.6. Re-rank the RRF top 50** with the preconfigured `.rerank-v1-elasticsearch` endpoint (a
`text_similarity_reranker` retriever: a **reranker** is a slower model that re-reads the query and each document
together and re-orders the top N). Measure the memory first (`GET _ml/trained_models/_stats`). On a laptop it
**does not fit next to E5**: the advanced profile gives ML models 2 GB, E5 needs ~1.5 GB and Elastic Rerank ~1.8 GB
(measured on 9.5.7, 2026-11-27; ELSER needs ~2.1 GB). One model at a time: stop the E5 deployment
(`POST _ml/trained_models/<deployment_id>/deployment/_stop`, the id is in the stats) and rerank a **BM25** top 50
instead of the RRF one, or just read the teacher's recorded output (slide D2) and say so in your notes rather than
crashing the cluster. *(Not tested by the teacher: optional.)*

> **Check Part A:** `python student/check.py A` → `Part A: 100% right · ✓ done, go to Part B`.

---

## Part B: relevance evaluation (45 min)

**The idea of this part.** "It looks better" is not an argument. You measure search quality on **judged queries**:
`data/judgments.json` holds 12 queries (11 English, 1 French), each with **graded** judgments made by hand by reading
the 64 tickets (0 = irrelevant, 1 = related, 2 = good, 3 = perfect answer).

- **recall@10** = the share of all relevant tickets that appear in the top 10;
- **nDCG@10** = are the best tickets **high** in the top 10? (gain 2^rating − 1, discounted by log2 of the rank,
  divided by the score of the ideal order);
- **MRR** (mean reciprocal rank) = 1 / rank of the first good answer, averaged over the queries.

**B.1 Implement the metrics.**
- *Goal:* write the five functions of `advanced/eval_relevance.py` yourself, so you know exactly what each number means.
- *Do:* fill the 5 TODOs (`dcg`, `ndcg_at_k`, `recall_at_k`, `reciprocal_rank`, `client_side_rrf`); the definitions
  are in the file's docstring. Check them offline:
  ```bash
  python advanced/eval_relevance.py --self-test
  ```
- *You should see:* `self-test OK`.

**B.2 Run the evaluation.**
- *Goal:* compare 5 strategies on the 12 queries: BM25 on one field, BM25 multi-analyzer, semantic, server-side RRF,
  and your client-side RRF.
- *Do:*
  ```bash
  python advanced/eval_relevance.py -v
  ```
- *You should see:*

  | strategy | nDCG@10 | recall@10 | MRR (mean reciprocal rank) |
  |---|---|---|---|
  | bm25_standard | 0.5427 | 0.3958 | 0.8750 |
  | bm25_multi | 0.6275 | 0.5289 | 0.9167 |
  | semantic | 0.7578 | 0.6824 | 0.9167 |
  | hybrid_rrf | 0.7153 | 0.5950 | 1.0000 |
  | client_rrf | 0.7153 | 0.5950 | 1.0000 |

  Your `client_rrf` must equal the server's `hybrid_rrf`: same formula, Σ 1 / (60 + rank).

**Discuss (write 3 sentences each):**
1. **B.2a** Semantic has the best mean nDCG, yet hybrid has the best MRR (the first good answer is always at rank 1).
   **Which one do you ship for a support search box? For an agent that reads the top 10?**
2. **B.2b** Look at the per-query table: semantic **loses** Q05 (0.385 vs 0.597 for BM25 multi, "cannot return my bike
   because the station is full"). Read its top 10 with a `semantic` query on that text (size 10): why?
3. **B.2c** With 12 queries, is the 0.04 gap between semantic and hybrid meaningful? What would you need (number of
   queries, a paired test, more judges)?

**B.3 Know what your metric divides by.**
- *Goal:* compare your nDCG with the one of Elasticsearch's built-in evaluation API, and find why they differ.
- *New words:* **`_rank_eval`** = Elasticsearch API that runs judged queries and computes a metric server-side.
- *Do:*
  ```bash
  python advanced/eval_relevance.py --rank-eval
  ```
- *You should see:* `_rank_eval bm25_multi recall@10 = 0.5289` (the **headline** line: the same value as your
  script's `bm25_multi` recall in B.2), then `nDCG@10 = 0.6618`, but your script says **0.6275** nDCG for the same
  run. Find the query with the biggest nDCG difference (Q06 "flat tyre": 1.0 vs 0.587). BM25 returns **one** hit
  (T006, rating 3); the French ticket T022 "Pneu crevé" (rating 3 too) is missed, and `_rank_eval`'s own recall@10 for
  Q06 says so: **0.333**. `_rank_eval` builds the ideal nDCG ranking from the hits it got, so a query that finds
  **fewer** hits can score **better**; recall divides by **all** judged relevant documents, so a miss always costs.
  Your nDCG implementation uses all judged documents. **Rule for your project: report recall@10 first, then
  nDCG/MRR, and never read a `_rank_eval` nDCG of 1.0 without its recall.** (Measured on 9.5.7: nDCG 2026-11-25,
  recall 2026-11-28. Check the `dcg` metric documentation and decide which nDCG definition your team uses.)

**B.4 What the licence pays for.**
- *Goal:* know which of today's features you can use on the free licence of your project.
- *New words:* **Basic** = the free licence that never expires; **trial** = all features for 30 days.
- *Read:* on Basic (tested on 9.5.7), Elasticsearch refuses with HTTP 403 the local inference endpoint and the
  `semantic` query ("non-compliant for [inference]"), the RRF retriever, and creating or executing Agent Builder tools
  ("require an Enterprise license or higher"; only listing the built-in tools still answers 200, re-tested
  2026-11-28). Hybrid search is still possible on Basic if you do the expensive parts yourself: compute the embeddings
  outside (e.g. in Python), run the two queries, and fuse them client-side with your `client_side_rrf`. *(That kNN on a
  self-filled `dense_vector` field works on Basic was not tested by the teacher.)*
- *You should see:* a choice to defend. **Discuss:** build or buy? What does that choice look like for a data platform
  team?

> **Check Part B:** `python student/check.py B` → `Part B: 100% right · ✓ done, go to Part C` (it runs your
> `eval_relevance.py --self-test`, then the evaluation).

---

## Part C: tools for agents, over MCP, with least privilege (40 min)

**The idea of this part.** An AI agent (an LLM that calls functions) should not get "the database": it should get a
few **tools**, each a documented, typed, narrow access path, and a key that only allows what those tools need.
**Elastic Agent Builder** (Kibana, GA since 9.3) exposes such tools. No LLM is needed: we create tools and call them
**exactly as an agent would**, directly and over the **Model Context Protocol** (MCP). Requests:
`solutions/C_agent_builder.es`. Lines starting with `kbn:` go to Kibana's API in the Console.

**C.1 The built-in tools.**
- *Goal:* see what an agent could do with the tools Kibana gives by default.
- *New words:* **tool** = a function an agent may call, with a name, a description (read by the LLM) and parameters.
- *Do:* `GET kbn:/api/agent_builder/tools`.
- *You should see:* the built-in `platform.core.*` tools (search, ES|QL execution, list indices…) and more. Question:
  **which of them would you NOT give to an agent that answers questions from the public?**

**C.2 A governed tool.**
- *Goal:* give the agent one safe question to ask, "how often is station X empty?", instead of the whole Console.
- *New words:* **`esql` tool** = a stored ES|QL query with typed parameters (`?pattern`); the agent fills the
  parameters only, it cannot change the query.
- *Do:* create the tool `velib.station_emptiness`: share of polls with 0 bikes per station, for stations whose name
  matches a pattern (the episode-4 query with `station.name.keyword LIKE ?pattern`):
  ```text
  POST kbn:/api/agent_builder/tools
  { "id": "velib.station_emptiness", "type": "esql",
    "description": "___ (one or two sentences written for the LLM: what it answers, on which data)",
    "configuration": {
      "query": "FROM velib-status | WHERE is_valid AND is_renting AND station.name.keyword LIKE ?pattern | ___",
      "params": { "pattern": { "type": "___", "description": "Wildcard pattern on the station name, e.g. *Bastille*" } } } }
  ```
  *Gotcha: parameter types are `string`, `integer`, `float`, `boolean`, `date`, `array` (not `keyword`: HTTP 400).*
- *You should see:* the tool in Agent Builder (<http://localhost:5601/app/agent_builder/tools>). **This is the
  context-layer idea: curated, documented, typed access paths instead of "here is the database".**

**C.3 Call it like an agent.**
- *Goal:* check the tool's answer and see what an agent would see.
- *Do:* `POST kbn:/api/agent_builder/tools/_execute` with `{"tool_id": "velib.station_emptiness", "tool_params":
  {"pattern": "*Gare*"}}`.
- *You should see:* Gare - Aristide Briand (0.145) first, then Gare du Nord - Place de Valenciennes. The result
  contains the **ES|QL query that was actually run**: the audit trail of what the agent saw.

**C.4 The generic tool.**
- *Goal:* compare with a tool that can run anything.
- *Do:* `_execute` the built-in `platform.core.execute_esql` with `{"query": "FROM velib-status | STATS n = COUNT(*)
  BY quality_flags | SORT n DESC"}`.
- *You should see:* the counts per quality flag: same power as the Console. Question: **who should get it?**

**C.5 MCP.**
- *Goal:* call the same tools the way an MCP host (Claude Desktop, VS Code, Cursor…) would.
- *New words:* **MCP** = an open protocol for agents to list and call tools: JSON-RPC 2.0 over *Streamable HTTP*;
  endpoint `{KIBANA_URL}/api/agent_builder/mcp`.
- *Do:* the Console cannot call it (HTTP 406: an MCP client must send `Accept: application/json, text/event-stream`).
  Use the standard-library client:
  ```bash
  python solutions/mcp_client.py --query namespace=velib
  python solutions/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Bastille*"}'
  ```
- *You should see:* `server: elastic-mcp-server` · `tools/list: 1 tools` (without `--query namespace=velib`: 67 tools,
  and an agent gets lost in that many) · result for Bastille - Beaumarchais ≈ 0.102. Over MCP the tool is named
  `velib_station_emptiness` (dots become underscores). *The `namespace` filter worked when we tested it on 9.5.7, but we
  did not find it in the documentation: treat it as unstable.* Read `mcp_client.py` (≈ 100 lines): `initialize` →
  `notifications/initialized` → `tools/list` → `tools/call`, with an `Mcp-Session-Id` header. That is all an MCP
  client is.

**C.6 Least privilege.**
- *Goal:* give the agent a key that can read the Vélib' data and use Agent Builder, and **nothing else**.
- *New words:* **API key** = a credential with its own role, an expiry, revocable alone; **role** = the privileges:
  cluster, index (`read`, `view_index_metadata`) and application (Kibana features).
- *Do:* `POST _security/api_key` with `"expiration": "7d"` and one role descriptor that grants **only**: `read` +
  `view_index_metadata` on `velib-*`, cluster `monitor_inference`, and the Kibana application privilege
  `feature_agentBuilder.read` (application `kibana-.kibana`, resources `*`). Then call MCP with it:
  ```bash
  export ES_API_KEY=<the "encoded" value>     # never commit it, never paste it in a chat
  python solutions/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Gare*"}'
  ```
  Now try to make the agent read Kibana's own index through the generic ES|QL tool
  (`platform_core_execute_esql` with `FROM .kibana | LIMIT 1`).
- *You should see (tested):* the station tool still answers; the `.kibana` call returns no rows, and a direct
  `GET .kibana/_search` with the same key is HTTP 403. Question: **where is the access decided: in the tool, in Kibana
  or in Elasticsearch?** Tools shape *what is easy*; roles decide *what is possible*.

**Stretch C.7 (row-level governance).** Add a `"query"` to the index privilege of the key (document-level security,
trial licence), e.g. `{ "wildcard": { "station.name.keyword": "Gare du Nord*" } }`, and show that the same tool returns
different answers for two keys. *(Not tested by the teacher.)*

> **Check Part C:** `python student/check.py C` → `Part C: 100% right · ✓ done, the advanced lab is finished`.

---

## Debrief (10 min): what would you put in production?

**D.** Prepare one sentence per line:

- Retrieval: BM25 multi-analyzer, semantic, hybrid or hybrid + rerank, and which metric proves it on **your** queries.
- Cost: the E5 model needs ~1.5 GB of RAM per allocation. ELSER and rerankers need more. Who pays for idle allocations?
- Governance: which tools, which role, which audit trail. This is the input of the Data Mesh project: how would another
  group consume *your* data product through tools?

Clean up: `DELETE _inference/text_embedding/lab-e5-small?force=true` (frees ~1.5 GB), then, from the lab root,
`docker compose -f compose/docker-compose.yml down -v`.
The trial licence is local and lasts 30 days. `down -v` deletes it with the data, and the next `up` starts a new one.
