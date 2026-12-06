-- Cassandra demo 2027 — step 2: load the Velib' data (2 simulated days, 200 stations, every 5 min)
-- Run: docker exec -it cassdemo-n1 cqlsh -f /demo/cql/02_load.cql      (~10-30 s on a laptop)
-- COPY is a cqlsh command (client side, fine for a demo); production loads use a driver,
-- Spark (spark-cassandra-connector) or the bulk loader.

COPY velib.stations (station_id, station_code, name, lat, lon, capacity, location)
  FROM '/demo/data/stations.csv' WITH HEADER = true;

COPY velib.station_status_by_day (station_id, day, ts, bikes, mechanical, ebikes, docks, is_renting)
  FROM '/demo/data/station_status.csv' WITH HEADER = true AND BOOLSTYLE = '1,0';

COPY velib.station_latest (station_id, day, ts, bikes, mechanical, ebikes, docks, is_renting)
  FROM '/demo/data/station_latest.csv' WITH HEADER = true AND BOOLSTYLE = '1,0';
