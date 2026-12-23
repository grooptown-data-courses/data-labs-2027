"""Advanced lab, part B - offline relevance evaluation (STUDENT SKELETON: fill the 5 TODOs).

Runs the 12 judged queries of data/judgments.json against velib-tickets-sem with several
retrieval strategies and prints nDCG@10, recall@10 and MRR per strategy (and per query with -v).

    python advanced/eval_relevance.py --self-test      # checks your metric functions offline (no cluster)
    python advanced/eval_relevance.py [-v]             # the real evaluation (needs part A done)
    python advanced/eval_relevance.py --rank-eval      # Elasticsearch's own recall@10 + nDCG for bm25_multi: compare!

Definitions (graded relevance 0-3 in data/judgments.json; written by AI, checked twice by AI, not by a person):
    DCG@k  = sum_{i=1..k} (2^rel_i - 1) / log2(i + 1)          (i = rank, starting at 1)
    nDCG@k = DCG@k / IDCG@k    IDCG = DCG of the ideal ordering of ALL judged documents of the query
    recall@k = relevant documents (rating >= 1) in the top k / all relevant documents
    MRR    = mean over queries of 1 / rank of the first document with rating >= 2 (0 if none)
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAB / "student"))
import labenv  # noqa: E402

JUDGMENTS = LAB / "data" / "judgments.json"
LEX_FIELDS = ["text", "text.en", "text.fr"]


# --------------------------------------------------------------------------- metrics
def dcg(rels: list[int]) -> float:
    """rels = ratings in ranked order (rels[0] is rank 1)."""
    raise NotImplementedError("TODO 1: discounted cumulative gain")

def ndcg_at_k(ranked_ids: list[str], ratings: dict[str, int], k: int) -> float:
    """ranked_ids = the documents returned, best first; ratings = {doc_id: 0..3}, unjudged = 0."""
    raise NotImplementedError("TODO 2: nDCG@k (ideal = all judged documents, sorted)")

def recall_at_k(ranked_ids: list[str], ratings: dict[str, int], k: int) -> float:
    raise NotImplementedError("TODO 3: recall@k")

def reciprocal_rank(ranked_ids: list[str], ratings: dict[str, int], good: int = 2) -> float:
    raise NotImplementedError("TODO 4: reciprocal rank of the first 'good' document")

# --------------------------------------------------------------------------- strategies
def bm25_standard(q):   # one field, standard analyzer: the naive baseline
    return {"query": {"match": {"text": q}}}


def bm25_multi(q):      # standard + english + french analyses
    return {"query": {"multi_match": {"query": q, "fields": LEX_FIELDS, "type": "most_fields"}}}


def semantic(q):        # dense vectors (multilingual-e5-small), kNN
    return {"query": {"semantic": {"field": "text_semantic", "query": q}}}


def hybrid_rrf(q):      # Reciprocal Rank Fusion of bm25_multi and semantic (server side, needs trial/Enterprise)
    return {"retriever": {"rrf": {"retrievers": [
        {"standard": bm25_multi(q)}, {"standard": semantic(q)}], "rank_window_size": 50, "rank_constant": 60}}}


STRATEGIES = {"bm25_standard": bm25_standard, "bm25_multi": bm25_multi,
              "semantic": semantic, "hybrid_rrf": hybrid_rrf}


def client_side_rrf(lists: list[list[str]], k: int = 60) -> list[str]:
    """RRF without a licence: score(d) = sum over lists of 1 / (k + rank), rank starting at 1. Works on Basic.
    Return the doc ids sorted by decreasing score (ties: by id)."""
    raise NotImplementedError("TODO 5: client-side Reciprocal Rank Fusion")

def search_ids(es, index: str, body: dict, size: int) -> list[str]:
    r = es.search(index=index, size=size, source=False, **body)
    return [h["_id"] for h in r["hits"]["hits"]]


def self_test() -> None:
    """Hand-computable cases. Run it before the real evaluation."""
    def close(x, y):
        return abs(x - y) < 1e-3
    assert close(dcg([3, 2, 0]), 7 + 3 / math.log2(3)), "dcg"
    assert close(ndcg_at_k(["a", "b"], {"a": 3, "b": 2}, 10), 1.0), "perfect ranking -> 1"
    assert close(ndcg_at_k(["b", "a"], {"a": 3, "b": 2}, 10), (3 + 7 / math.log2(3)) / (7 + 3 / math.log2(3))), "swapped"
    assert close(ndcg_at_k(["a"], {"a": 3, "z": 3}, 10), 7 / (7 + 7 / math.log2(3))), "a missed relevant doc must cost"
    assert close(recall_at_k(["a", "x", "b"], {"a": 1, "b": 2, "c": 3, "d": 0}, 2), 1 / 3), "recall"
    assert close(reciprocal_rank(["x", "a", "b"], {"a": 1, "b": 2}), 1 / 3), "MRR uses rating >= 2"
    assert client_side_rrf([["a", "b"], ["b", "c"]])[0] == "b", "b is in both lists"
    print("self-test OK")


# --------------------------------------------------------------------------- main
def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--index", default="velib-tickets-sem")
    p.add_argument("--k", type=int, default=10)
    p.add_argument("-v", "--verbose", action="store_true")
    p.add_argument("--rank-eval", action="store_true")
    p.add_argument("--self-test", action="store_true")
    a = p.parse_args()
    if a.self_test:
        self_test()
        return
    es = labenv.es_client(request_timeout=120)
    queries = json.loads(JUDGMENTS.read_text(encoding="utf-8"))["queries"]

    if a.rank_eval:
        reqs = [{"id": q["id"], "request": bm25_multi(q["text"]),
                 "ratings": [{"_index": a.index, "_id": d, "rating": r} for d, r in q["ratings"].items()]}
                for q in queries]
        # recall@k first: its denominator is ALL judged relevant documents, so missing a document always costs.
        # _rank_eval's nDCG builds its ideal list from the RETURNED hits only (#318f): read it next to recall.
        rec = es.rank_eval(index=a.index, requests=reqs,
                           metric={"recall": {"k": a.k, "relevant_rating_threshold": 1}})
        r = es.rank_eval(index=a.index, requests=reqs, metric={"dcg": {"k": a.k, "normalize": True}})
        print(f"_rank_eval bm25_multi recall@{a.k} = {rec['metric_score']:.4f}   (headline metric)")
        print(f"_rank_eval bm25_multi nDCG@{a.k} = {r['metric_score']:.4f}")
        print(f"  query  recall@{a.k}  nDCG@{a.k}  unrated in top {a.k}")
        for qid in sorted(r["details"]):
            d = r["details"][qid]
            print(f"  {qid}   {rec['details'][qid]['metric_score']:.4f}     {d['metric_score']:.4f}  "
                  f"{len(d['unrated_docs'])}")
        return

    rows = {}
    runs: dict[str, dict[str, list[str]]] = {}
    for name, fn in STRATEGIES.items():
        runs[name] = {q["id"]: search_ids(es, a.index, fn(q["text"]), 50) for q in queries}
    runs["client_rrf"] = {q["id"]: client_side_rrf([runs["bm25_multi"][q["id"]], runs["semantic"][q["id"]]])
                          for q in queries}

    print(f"{'strategy':<15} {'nDCG@'+str(a.k):>9} {'recall@'+str(a.k):>10} {'MRR':>7}")
    for name, run in runs.items():
        n = [ndcg_at_k(run[q["id"]], q["ratings"], a.k) for q in queries]
        rc = [recall_at_k(run[q["id"]], q["ratings"], a.k) for q in queries]
        mrr = [reciprocal_rank(run[q["id"]], q["ratings"]) for q in queries]
        rows[name] = n
        print(f"{name:<15} {statistics.mean(n):>9.4f} {statistics.mean(rc):>10.4f} {statistics.mean(mrr):>7.4f}")

    if a.verbose:
        print("\nnDCG@%d per query" % a.k)
        print(f"{'query':<5} {'lang':<4} " + " ".join(f"{n[:12]:>12}" for n in runs) + "  text")
        for i, q in enumerate(queries):
            print(f"{q['id']:<5} {q['lang']:<4} " + " ".join(f"{rows[n][i]:>12.3f}" for n in runs) + f"  {q['text']}")


if __name__ == "__main__":
    main()
