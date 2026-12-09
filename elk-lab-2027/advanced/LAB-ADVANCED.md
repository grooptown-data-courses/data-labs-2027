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

**How you know you are right.** Write the requests of A.4 and A.5 under their `###` headers in the Console
(imported from `student/console_start.txt`, see "How you know you are right" in `student/LAB.md`), click
**Export requests** (or paste them into `student/my_queries.es`), then run `python student/check.py --advanced` (or `A`, `B`, `C`): ✓ / ✗ per step with a
hint, and a progress line `Part A: 4 / 6 steps done (67%)`. It is read-only. The explained answers of every question
(`0.1` … `D`) are in `advanced/ANSWERS.md`, folded: open them after you tried.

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

You know the concepts (or read `../student/LAB.md`). Do not write the core lab again: replay its solutions in one go
(8 s measured on the teacher's machine: it creates the indices, the pipeline and the data stream, loads the data and imports the dashboard), then
**read** the solution files `solutions/01…06` and answer the questions in bold:
```bash
python tools/verify_lab.py          # PASS 01_analysis_mapping … PASS 06_tickets_text, ALL PASSED
```

1. **0.1 Analyzers.** The standard analyzer does **not** stem (`foxes` stays `foxes`); `english` stems and drops stop words.
   **In a corpus mixing English and French, which analyzer do you put on the text field?** (Episode 6 shows the
   answer used here: one field, three analyses, `text` / `text.en` / `text.fr`.)
2. **0.2 Ingestion path (decided for this lab: read the reasoning, you will defend yours in the project).** We load with the
   official Python client (`helpers.streaming_bulk`) and clean **server-side** with an ingest pipeline attached to the
   data stream as `index.default_pipeline` (episode 3). Every producer gets the same cleaning, a duplicate is refused
   (deterministic `_id` + `op_type: create`, 2 400 duplicates refused, 111 600 created), and the pipeline is tested with
   `_simulate` before loading.

   | Path | When it is the right choice | Why not here |
   |---|---|---|
   | Client bulk + ingest pipeline (**chosen**) | you own the producer (Spark, Airflow, a service), data already in files/Kafka | — |
   | Elastic Agent + Fleet integration | logs/metrics of hosts and well-known products (nginx, k8s, cloud audit logs): 400+ ready integrations | the Vélib' feed has no integration, Fleet adds a server to run |
   | Logstash | heavy transformations, many outputs, on-prem pipelines already running Logstash | one more JVM; ingest pipelines cover our cleaning |
   | Kafka Connect Elasticsearch sink | the data is already in Kafka (see the Kafka lab) | same pipeline could be the sink's target: a good project extension |

3. **0.3 Data stream + ILM (index lifecycle management)**: `GET _data_stream/velib-status`. **Why is `velib-status` append-only, and what does a
   rollover do to an aggregation's cost?**

---

## Part A: semantic and hybrid search (50 min)

Use the tickets (64 synthetic maintenance tickets, 39 English, 25 French). Requests: `solutions/A1_semantic_hybrid.es`
is the reference. Try first, then compare.

**A.1** `GET _inference`: the cluster already knows endpoints (ELSER, E5, a reranker), **nothing is deployed yet**.

**A.2 Your own inference endpoint.** Create `text_embedding/lab-e5-small` with the `elasticsearch` service, model
`.multilingual-e5-small` (open weights, 384 dimensions, multilingual), **1 allocation × 1 thread**. Add
`?timeout=300s`: the first call downloads (~470 MB) and deploys the model.
- **Why not the preconfigured `.multilingual-e5-small-elasticsearch` endpoint?** Look at its
  `adaptive_allocations` in `GET _inference`: min 0, max 32. It can scale to zero (cold start on the next query)
  and up beyond your RAM. A fixed size = a predictable cost; in production you size it like any other service.
- Then `GET _ml/trained_models/_stats`: find `model_size_bytes` (≈ 470 MB) and `required_native_memory_bytes`
  (≈ 1.5 GB). **Why three times the file size?** (Some error messages print only ~478 MB: trust the stats.)
- `POST _inference/text_embedding/lab-e5-small` with `{"input": "bike will not unlock from the dock"}`: 384 floats.

**A.3** Mapping `velib-tickets-sem`: the episode-6 mapping (`text`, `text.en`, `text.fr`) **plus**
`"text_semantic": { "type": "semantic_text", "inference_id": "lab-e5-small" }`, with `title` and `body` copied to both.
Load: `python student/load_data.py tickets --index velib-tickets-sem` (64 documents, embedded at ingest time).
`semantic_text` does the chunking, the embedding call and the vector mapping for you. **Find out (`_mapping`,
`fields: ["_inference_fields"]`) where the vectors are stored, and why they are not in `_source` by default.**

**A.4 One French question, three searches** (`"vélo bloqué à la borne"`, "bike stuck at the dock"):
(a) BM25 `multi_match` on `text`, `text.en`, `text.fr`; (b) `semantic` query on `text_semantic`;
(c) the **RRF (reciprocal rank fusion) retriever** combining (a) and (b) (`rank_window_size` 50, `rank_constant` 60).
> Check (top 3): BM25 T012, T002, T035 · semantic T012, T056 ("Borne qui ne libère pas le vélo"), T042 · RRF T012, T056, T002.
> Semantic found T056, which shares almost no word with the question. But look at the rest of the semantic top 6:
> "Aucune place libre", "Batterie à plat", "Vélos dégradés", "Freins inefficaces". **What do they have in common?**
> (Answer: they are French. A small multilingual model partly encodes the *language*, and on a French query the
> French tickets win whatever their topic. Keep this in mind for part B.)

**A.5** Semantic search also works in **ES|QL**: `FROM velib-tickets-sem METADATA _score | WHERE MATCH(text_semantic,
"electric bike battery dead") AND category != "app_issue" | KEEP ticket_id, lang, category, title, _score | SORT _score DESC | LIMIT 5`.
> Check: T003, T033, T036, T019 (French!), T006. Note the scores: 0.935 … 0.921, all close together. **What does
> that tell you about using a fixed score threshold with dense vectors?**

**Stretch A.6.** Re-rank the RRF top 50 with the preconfigured `.rerank-v1-elasticsearch` endpoint (a
`text_similarity_reranker` retriever). Measure the memory first (`GET _ml/trained_models/_stats`). On a laptop it
**does not fit next to E5**: the advanced profile gives ML models 2 GB, E5 needs ~1.5 GB and Elastic Rerank ~1.8 GB
(measured on 9.5.7, 2026-11-27; ELSER needs ~2.1 GB). One model at a time: stop the E5 deployment
(`POST _ml/trained_models/<deployment_id>/deployment/_stop`, the id is in the stats) and rerank a **BM25** top 50
instead of the RRF one, or just read the teacher's recorded output (slide D2) and say so in your notes rather than
crashing the cluster. *(Not tested by the teacher: optional.)*

> **Check Part A:** `python student/check.py A` → `Part A: 6 / 6 steps done (100%)`.

---

## Part B: relevance evaluation (45 min)

`data/judgments.json`: 12 queries (11 English, 1 French), each with **graded** judgments
(0 = irrelevant, 1 = related, 2 = good, 3 = perfect answer). Judgments were made by hand by reading the 64 tickets.

**B.1 Implement the metrics** in `advanced/eval_relevance.py` (5 TODOs: `dcg`, `ndcg_at_k`, `recall_at_k`,
`reciprocal_rank`, `client_side_rrf`). Definitions are in the file's docstring. Check them offline:
```bash
python advanced/eval_relevance.py --self-test      # -> self-test OK
```

**B.2 Run the evaluation** (5 strategies: BM25 on one field, BM25 multi-analyzer, semantic, server-side RRF,
your client-side RRF):
```bash
python advanced/eval_relevance.py -v
```
> Check:
>
> | strategy | nDCG@10 | recall@10 | MRR (mean reciprocal rank) |
> |---|---|---|---|
> | bm25_standard | 0.5427 | 0.3958 | 0.8750 |
> | bm25_multi | 0.6275 | 0.5289 | 0.9167 |
> | semantic | 0.7578 | 0.6824 | 0.9167 |
> | hybrid_rrf | 0.7153 | 0.5950 | 1.0000 |
> | client_rrf | 0.7153 | 0.5950 | 1.0000 |
>
> Your `client_rrf` must equal the server's `hybrid_rrf`: same formula, Σ 1 / (60 + rank).

**Discuss (write 3 sentences each):**
1. **B.2a** Semantic has the best mean nDCG, yet hybrid has the best MRR (the first good answer is always at rank 1).
   **Which one do you ship for a support search box? For an agent that reads the top 10?**
2. **B.2b** Look at the per-query table: semantic **loses** Q05 (0.385 vs 0.597 for BM25 multi, "cannot return my bike because
   the station is full"). Read its top 10 with a quick `semantic` query: why?
3. **B.2c** With 12 queries, is the 0.04 gap between semantic and hybrid meaningful? What would you need (number of queries,
   a paired test, more judges)?

**B.3 Know what your metric divides by.** Elasticsearch has a built-in evaluation API:
```bash
python advanced/eval_relevance.py --rank-eval
```
> Check: `_rank_eval bm25_multi recall@10 = 0.5289` (the **headline** line: the same value as your script's
> `bm25_multi` recall in B.2), then `nDCG@10 = 0.6618`, but your script says **0.6275** nDCG for the same run. Find
> the query with the biggest nDCG difference (Q06 "flat tyre": 1.0 vs 0.587). BM25 returns **one** hit (T006,
> rating 3); the French ticket T022 "Pneu crevé" (rating 3 too) is missed, and `_rank_eval`'s own recall@10 for Q06
> says so: **0.333**. `_rank_eval` builds the ideal nDCG ranking from the hits it got, so a query that finds **fewer** hits
> can score **better**; recall divides by **all** judged relevant documents, so a miss always costs. Your nDCG
> implementation uses all judged documents. **Rule for your project: report recall@10 first, then nDCG/MRR, and
> never read a `_rank_eval` nDCG of 1.0 without its recall.** (Measured on 9.5.7: nDCG 2026-11-25, recall
> 2026-11-28. Check the `dcg` metric documentation and decide which nDCG definition your team uses.)

**B.4 What the licence pays for.** On the free Basic licence (tested on 9.5.7), Elasticsearch refuses with HTTP 403
the local inference endpoint and the `semantic` query ("non-compliant for [inference]"), the RRF retriever, and
creating or executing Agent Builder tools ("require an Enterprise license or higher"; only listing the built-in tools
still answers 200, re-tested 2026-11-28). Hybrid search is still possible on Basic if you do the
expensive parts yourself: compute the embeddings outside (e.g. in Python), run the two queries, and fuse them
client-side with your `client_side_rrf`. *(That kNN on a self-filled `dense_vector` field works on Basic was not
tested by the teacher.)* **Discuss:** build or buy? What does that choice look like for a data platform team?

> **Check Part B:** `python student/check.py B` → `Part B: 2 / 2 steps done (100%)` (it runs your
> `eval_relevance.py --self-test`, then the evaluation).

---

## Part C: tools for agents, over MCP, with least privilege (40 min)

**Elastic Agent Builder** (Kibana, GA since 9.3) exposes *tools* that agents can call. No LLM is needed for this part:
we create tools and call them **exactly as an agent would**, directly and over the **Model Context Protocol** (MCP).
Requests: `solutions/C_agent_builder.es`. Lines starting with `kbn:` go to Kibana's API in the Console.

**C.1** `GET kbn:/api/agent_builder/tools`: the built-in `platform.core.*` tools (search, ES|QL execution, list
indices…) and more. **Which of them would you NOT give to an agent that answers questions from the public?**

**C.2 A governed tool.** Create an `esql` tool `velib.station_emptiness`: share of polls with 0 bikes per station, for
stations whose name matches a pattern (the episode-4 query with `station.name.keyword LIKE ?pattern`). Parameter
`pattern`, type `string`, with a description the LLM will read.
*Gotcha: parameter types are `string`, `integer`, `float`, `boolean`, `date`, `array` (not `keyword`: HTTP 400).*
The agent can only fill the parameter: it cannot run arbitrary queries. **This is the context-layer idea: curated,
documented, typed access paths instead of "here is the database".**

**C.3** `POST kbn:/api/agent_builder/tools/_execute` with `{"tool_id": "velib.station_emptiness", "tool_params":
{"pattern": "*Gare*"}}`.
> Check: Gare - Aristide Briand (0.145) first, then Gare du Nord - Place de Valenciennes. The result contains the
> **ES|QL query that was actually run**: the audit trail of what the agent saw.

**C.4** Compare with the generic `platform.core.execute_esql` tool. Same power as the Console. Who should get it?

**C.5 MCP.** Endpoint `{KIBANA_URL}/api/agent_builder/mcp`, JSON-RPC 2.0 over *Streamable HTTP*. The Console cannot
call it (it answers HTTP 406: an MCP client must send `Accept: application/json, text/event-stream`). Use the
standard-library client:
```bash
python solutions/mcp_client.py --query namespace=velib
python solutions/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Bastille*"}'
```
> Check: `server: elastic-mcp-server` · `tools/list: 1 tools` (without `--query namespace=velib`: 67 tools, and an agent
> gets lost in that many) · result for Bastille - Beaumarchais ≈ 0.102. Note that over MCP the tool is named
> `velib_station_emptiness` (dots become underscores).
> *The `namespace` filter worked when we tested it on 9.5.7, but we did not find it in the documentation: treat it as unstable.*

Read `mcp_client.py` (≈ 100 lines): `initialize` → `notifications/initialized` → `tools/list` → `tools/call`, with an
`Mcp-Session-Id` header. That is all an MCP client is. Any MCP host (Claude Desktop, VS Code, Cursor…) can be pointed
at this URL with an API key. You do not need to do that in the lab.

**C.6 Least privilege.** Never give an agent the `elastic` superuser. Create an API key (`POST _security/api_key`,
expiration 7 d) whose role grants **only**: `read` + `view_index_metadata` on `velib-*`, cluster `monitor_inference`,
and the Kibana application privilege `feature_agentBuilder.read` (application `kibana-.kibana`, resources `*`).
Then call MCP with it:
```bash
export ES_API_KEY=<the "encoded" value>     # never commit it, never paste it in a chat
python solutions/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Gare*"}'
```
Now try to make the agent read Kibana's own index through the generic ES|QL tool
(`platform_core_execute_esql` with `FROM .kibana | LIMIT 1`). What do you get, and **where** is the access decided:
in the tool, in Kibana or in Elasticsearch?
> Check (tested): the tool call returns no rows, and a direct `GET .kibana/_search` with the same key is HTTP 403.
> Security is enforced by Elasticsearch on the key's role, **whatever the tool**. Tools shape *what is easy*; roles
> decide *what is possible*.

**Stretch C.7 (row-level governance).** Add `"query": { "term": { "station.name.keyword": "…" } }` to the index
privilege (document-level security, trial licence) and show that the same tool returns different answers for two
keys. *(Not tested by the teacher.)*

> **Check Part C:** `python student/check.py C` → `Part C: 3 / 3 steps done (100%)`.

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
