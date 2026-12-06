-- Cassandra demo 2027 — step 7 (optional, 3 min): vector search = SAI on a vector column
-- Run: docker exec -it cassdemo-n1 cqlsh -f /demo/cql/07_vector.cql
-- Q4 "the 5 stations nearest to me". A 2-D vector [lat, lon] keeps it visible; in real
-- applications the vectors are embeddings (hundreds of dimensions) of texts or images, and the
-- same query finds the most similar documents (the retrieval step of RAG).
-- Caveat: Euclidean distance on raw degrees is only approximate (1 degree of longitude is
-- ~73 km in Paris vs ~111 km for latitude); good enough to rank nearby stations, not for metres.
USE velib;

CREATE INDEX IF NOT EXISTS stations_location_ann ON stations (location) USING 'sai'
  WITH OPTIONS = {'similarity_function': 'euclidean'};
-- -> warning in 5.0.9: "SAI ANN indexes on vector columns are experimental": LIMIT mandatory, no paging,
--    and a consistency level above ONE is silently DOWNGRADED to ONE (warning "Top-K queries can only be
--    run with consistency level ONE ...": tested at QUORUM, student task 4c).

-- Hotel de Ville, Paris (48.8566, 2.3522):
SELECT name, capacity, similarity_euclidean(location, [48.8566, 2.3522]) AS similarity
  FROM stations
 ORDER BY location ANN OF [48.8566, 2.3522]
 LIMIT 5;
