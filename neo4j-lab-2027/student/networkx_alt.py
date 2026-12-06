"""Part 5 without GDS — the same algorithms in Python with NetworkX (given: run it and compare with GDS).

Use it if the GDS plugin is missing, or to compare: Neo4j stores and queries the graph, Python analyses
a copy of it in memory (exactly what GDS does inside the database with its projections).

    pip install -r student/requirements.txt
    python student/networkx_alt.py
"""
import logging
import os
import warnings

import networkx as nx
from neo4j import GraphDatabase

SRC, DST = "Gare du Nord - Saint-Vincent de Paul", "Gare Montparnasse - Arrivée"


def main():
    warnings.simplefilter("ignore")
    logging.getLogger("neo4j").setLevel(logging.ERROR)
    driver = GraphDatabase.driver(os.environ.get("NEO4J_URI", "neo4j://localhost:7687"),
                                  auth=(os.environ.get("NEO4J_USER", "neo4j"),
                                        os.environ.get("NEO4J_PASSWORD", "neo4j-lab-2027")),
                                  warn_notification_severity="OFF")
    with driver:
        stations = driver.execute_query("MATCH (s:Station) RETURN s.station_id AS id, s.name AS name ORDER BY id").records
        near = driver.execute_query("MATCH (a:Station)-[n:NEAR]->(b:Station) "
                                    "RETURN a.station_id AS a, b.station_id AS b, n.meters AS m ORDER BY a, b").records
        flow = driver.execute_query("MATCH (a:Station)-[f:FLOW]->(b:Station) "
                                    "RETURN a.station_id AS a, b.station_id AS b, f.trips AS w ORDER BY a, b").records

    name = {r["id"]: r["name"] for r in stations}
    by_name = {v: k for k, v in name.items()}

    # --- 5.1 walking network: undirected, weighted by meters (all stations, even isolated ones)
    g = nx.Graph()
    g.add_nodes_from(name)
    g.add_weighted_edges_from((r["a"], r["b"], r["m"]) for r in near)
    print(f"near: {g.number_of_nodes()} nodes, {g.number_of_edges()} undirected edges")

    # --- 5.2 connected components
    comps = list(nx.connected_components(g))
    print(f"components: {len(comps)}, biggest: {max(map(len, comps))}, "
          f"isolated: {sum(1 for c in comps if len(c) == 1)}")
    mondor = next(c for c in comps if by_name["Hôpital Mondor"] in c)
    print("component of Hôpital Mondor:", sorted(name[i] for i in mondor))

    # --- 5.3 fewest hops vs fewest meters
    a, b = by_name[SRC], by_name[DST]
    hops = nx.shortest_path_length(g, a, b)
    meters, path = nx.single_source_dijkstra(g, a, b, weight="weight")
    print(f"{SRC} -> {DST}: fewest hops = {hops}; Dijkstra = {meters:.0f} m in {len(path) - 1} hops")

    # --- 5.5 PageRank on the directed trip network (weighted by trips).
    #     GDS and NetworkX normalise differently (GDS scores sum to ~ the node count, NetworkX scores sum to 1):
    #     compare the RANKING, not the numbers.
    d = nx.DiGraph()
    d.add_nodes_from(name)
    d.add_weighted_edges_from((r["a"], r["b"], r["w"]) for r in flow)
    pr = nx.pagerank(d, alpha=0.85, weight="weight")
    print("PageRank top 5:")
    for sid, score in sorted(pr.items(), key=lambda x: -x[1])[:5]:
        print(f"  {score * len(pr):6.2f}  {name[sid]}")

    # --- 5.6 communities (Louvain, NetworkX implementation, fixed seed) on the undirected trip network.
    #     The inputs are sorted by station_id above: with a fixed seed, Louvain still depends on node order.
    u = nx.Graph()
    u.add_nodes_from(name)
    for r in flow:  # a->b and b->a collapse into one undirected edge whose weight is the sum
        w = u.get_edge_data(r["a"], r["b"], {"weight": 0})["weight"]
        u.add_edge(r["a"], r["b"], weight=w + r["w"])
    communities = nx.community.louvain_communities(u, weight="weight", seed=42)
    q = nx.community.modularity(u, communities, weight="weight")
    sizes = sorted((len(c) for c in communities), reverse=True)
    print(f"Louvain: {len(communities)} communities, modularity {q:.2f}, biggest sizes {sizes[:6]}")


if __name__ == "__main__":
    main()
