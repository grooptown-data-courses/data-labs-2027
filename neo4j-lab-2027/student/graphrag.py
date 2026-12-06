"""Part 7 — GraphRAG on a context layer (starter: complete TODO 7.2).

An AI agent must answer a question about the data platform. Plain vector search finds the node whose
text looks like the question; the graph then adds what the text does not say: owner, lineage upstream,
open data-quality issues. The LLM only writes the answer from that context.

No paid API, no network: embeddings use the hashing trick (pure Python, deterministic) and the LLM step
is a stub by default. `--ollama MODEL` sends the same prompt to a local Ollama server instead (optional).

    python student/graphrag.py                       # default question, stub LLM
    python student/graphrag.py "Who owns the hourly aggregates?"
    python student/graphrag.py --vector-only         # what you get WITHOUT the graph step
    python student/graphrag.py --ollama mistral      # optional, needs `ollama serve` on localhost:11434

Needs: data/context-layer.cypher loaded (python tools/run_cypher.py data/context-layer.cypher).
"""
import argparse
import hashlib
import json
import logging
import math
import os
import re
import urllib.request
import warnings

from neo4j import GraphDatabase

DIM = 256
STOP = set("a an the of to in on at for by and or is are was be it its this that with from as what which who whom "
           "how do does can i we you my our their there when where why should would could about any".split())
DEFAULT_QUESTION = "Can I trust the empty station episodes for yesterday night, and who do I ask about them?"


# --- 1. Embeddings: hashing trick (each word lands in one of DIM buckets with a +1/-1 sign), L2-normalised.
#     A real system uses a sentence-embedding model; the graph part of the pipeline does not change.
def tokens(text):
    words = [w.rstrip("s") if len(w) > 3 else w for w in re.findall(r"[a-z0-9]+", text.lower())]
    words = [w for w in words if w not in STOP]
    return words + [a + "_" + b for a, b in zip(words, words[1:])]  # unigrams + bigrams


def embed(text):
    v = [0.0] * DIM
    for t in tokens(text):
        h = int.from_bytes(hashlib.md5(t.encode()).digest()[:4], "big")  # md5: stable across runs (hash() is not)
        v[h % DIM] += 1.0 if (h >> 31) & 1 else -1.0
    norm = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / norm for x in v]


# --- 2. Index the context layer: store one vector per :Searchable node, create the vector index.
def build_index(session):
    rows = session.run("MATCH (n:Searchable) RETURN elementId(n) AS id, n.text AS text").data()
    session.run("UNWIND $rows AS r MATCH (n) WHERE elementId(n) = r.id SET n.embedding = r.v",
                rows=[{"id": r["id"], "v": embed(r["text"])} for r in rows]).consume()
    session.run("CREATE VECTOR INDEX context_embedding IF NOT EXISTS FOR (n:Searchable) ON (n.embedding) "
                "OPTIONS {indexConfig: {`vector.dimensions`: $dim, `vector.similarity_function`: 'cosine'}}",
                dim=DIM).consume()
    session.run("CALL db.awaitIndexes(60)").consume()
    return len(rows)


# --- 3. Retrieve: k nearest nodes (SEARCH clause, Cypher 25; replaces db.index.vector.queryNodes).
SEARCH_QUERY = """
MATCH (n:Searchable)
  SEARCH n IN (VECTOR INDEX context_embedding FOR $vector LIMIT $k) SCORE AS score
RETURN elementId(n) AS id, [l IN labels(n) WHERE l <> 'Searchable'][0] AS kind,
       coalesce(n.name, n.title) AS name, n.text AS text, round(score, 3) AS score
ORDER BY score DESC
"""

# --- 4. Expand in the graph: from the hits, follow what an analyst would check.
#     (a) the datasets among the hits, plus the datasets that are ABOUT a glossary term found by the search
#     (b) for each dataset: its owner and contact, and the OPEN issues anywhere UPSTREAM in its lineage.
EXPAND_QUERY = """
// TODO 7.2 — replace this placeholder. Starting from the hits (elementId(hit) IN $ids):
//   1. keep the hits that are :Dataset or :Dashboard, and add the datasets that are ABOUT a :Term hit;
//   2. for each dataset d: its owner team (OWNED_BY) and the team contact;
//   3. the OPEN issues (HAS_ISSUE, status 'open') of d or of ANY dataset upstream of d
//      (follow USES|DERIVED_FROM zero or more times: a quantified relationship ->*), with the lineage path.
// Return one row per dataset with the columns: dataset, freshness, owner, contact,
//   open_issues = a list of maps {issue: <issue text>, via: <list of dataset names along the lineage>}
MATCH (hit:Searchable) WHERE elementId(hit) IN $ids AND hit:Dataset
RETURN hit.name AS dataset, hit.freshness AS freshness, null AS owner, null AS contact, [] AS open_issues
"""


def build_prompt(question, hits, facts):
    lines = ["You answer questions about a data platform. Use ONLY the context below; say if it is not enough.",
             "", "## Context: nodes found by vector search"]
    lines += [f"- [{h['kind']}] {h['text']}" for h in hits]
    if facts:
        lines += ["", "## Context: facts found by walking the graph"]
        for f in facts:
            lines.append(f"- dataset {f['dataset']} (freshness: {f['freshness']}), owner: {f['owner']} <{f['contact']}>")
            lines += [f"  - open issue upstream ({' -> '.join(x['via'])}): {x['issue']}" for x in f["open_issues"]]
    lines += ["", f"## Question\n{question}", "", "## Answer"]
    return "\n".join(lines)


# --- 5. Generate. The stub writes a templated answer from the structured facts (deterministic, testable).
def stub_llm(hits, facts):
    if not facts:
        return f"(stub) Closest description: {hits[0]['text']} The context has no owner or lineage facts: ask a human."
    parts = []
    for f in facts:
        s = f"{f['dataset']} is owned by the {f['owner']} ({f['contact']})"
        if f["open_issues"]:
            s += "; caution, open issue(s) upstream: " + " ".join(
                f"{x['issue'].removeprefix('Issue: ')} (via {' -> '.join(x['via'])})" for x in f["open_issues"])
        parts.append(s + ".")
    return "(stub) " + " ".join(parts)


def ollama_llm(model, prompt):
    req = urllib.request.Request("http://localhost:11434/api/generate", method="POST",
                                 data=json.dumps({"model": model, "prompt": prompt, "stream": False,
                                                  "options": {"temperature": 0, "seed": 42}}).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.load(r)["response"].strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("question", nargs="?", default=DEFAULT_QUESTION)
    ap.add_argument("-k", type=int, default=3)
    ap.add_argument("--vector-only", action="store_true", help="skip the graph expansion (baseline)")
    ap.add_argument("--ollama", metavar="MODEL", help="use a local Ollama model instead of the stub")
    a = ap.parse_args()
    warnings.simplefilter("ignore")
    logging.getLogger("neo4j").setLevel(logging.ERROR)

    driver = GraphDatabase.driver(os.environ.get("NEO4J_URI", "neo4j://localhost:7687"),
                                  auth=(os.environ.get("NEO4J_USER", "neo4j"),
                                        os.environ.get("NEO4J_PASSWORD", "neo4j-lab-2027")),
                                  warn_notification_severity="OFF")
    with driver, driver.session() as s:
        n = build_index(s)
        hits = s.run(SEARCH_QUERY, vector=embed(a.question), k=a.k).data()
        facts = [] if a.vector_only else s.run(EXPAND_QUERY, ids=[h["id"] for h in hits]).data()

    print(f"Indexed {n} context nodes ({DIM}-dim hashing embeddings).\n\nQuestion: {a.question}\n")
    print("Vector search hits:")
    for h in hits:
        print(f"  {h['score']:.3f}  [{h['kind']}] {h['name']}")
    prompt = build_prompt(a.question, hits, facts)
    print("\n----- prompt sent to the LLM -----\n" + prompt + "\n----- end of prompt -----\n")
    print(ollama_llm(a.ollama, prompt) if a.ollama else stub_llm(hits, facts))


if __name__ == "__main__":
    main()
