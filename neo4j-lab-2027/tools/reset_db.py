"""Empty the Neo4j database: every node and relationship, every constraint and index, every GDS projection.

Community Edition has a single user database (no CREATE DATABASE), so "start again" = this script
(or `docker compose down -v && docker compose up -d`, which takes longer).

    python tools/reset_db.py
"""
import logging
import os
import warnings

from neo4j import GraphDatabase


def main():
    warnings.simplefilter("ignore")
    logging.getLogger("neo4j").setLevel(logging.ERROR)
    driver = GraphDatabase.driver(os.environ.get("NEO4J_URI", "neo4j://localhost:7687"),
                                  auth=(os.environ.get("NEO4J_USER", "neo4j"),
                                        os.environ.get("NEO4J_PASSWORD", "neo4j-lab-2027")),
                                  warn_notification_severity="OFF")
    with driver, driver.session() as s:
        s.run("MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS").consume()
        constraints = [r["name"] for r in s.run("SHOW CONSTRAINTS YIELD name")]
        for name in constraints:
            s.run(f"DROP CONSTRAINT `{name}`").consume()
        # the two LOOKUP indexes (labels, relationship types) are built in: keep them
        indexes = [r["name"] for r in s.run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name")]
        for name in indexes:
            s.run(f"DROP INDEX `{name}`").consume()
        graphs = []
        try:
            graphs = [r["graphName"] for r in s.run("CALL gds.graph.list() YIELD graphName")]
            for g in graphs:
                s.run("CALL gds.graph.drop($g)", g=g).consume()
        except Exception:  # noqa: BLE001 — GDS not installed: nothing to drop
            pass
        left = s.run("MATCH (n) RETURN count(n) AS n").single()["n"]
    print(f"reset: {len(constraints)} constraints, {len(indexes)} indexes, {len(graphs)} GDS graphs dropped; "
          f"{left} nodes left")


if __name__ == "__main__":
    main()
