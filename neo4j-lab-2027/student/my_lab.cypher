// Neo4j lab — your worksheet. Write your queries here, run the whole file with
//     python tools/run_cypher.py student/my_lab.cypher
// or paste one statement at a time into Neo4j Browser (http://localhost:7474).
// Rules of this file: one statement ends with ';' at the END of a line; '// ---' lines become section titles.
// Replace every ___ (a blank) with your code. Statements you have not done yet: leave them commented out.

// --- Part 2.1 Constraints and the name index (given)
CREATE CONSTRAINT station_id IF NOT EXISTS FOR (s:Station) REQUIRE s.station_id IS UNIQUE;
CREATE CONSTRAINT area_code IF NOT EXISTS FOR (a:Area) REQUIRE a.code IS UNIQUE;
CREATE INDEX station_name IF NOT EXISTS FOR (s:Station) ON (s.name);

// --- Part 2.2 Stations (given: a worked example to read line by line)
LOAD CSV WITH HEADERS FROM 'file:///stations.csv' AS row
MERGE (s:Station {station_id: toInteger(row.station_id)})
SET s.code = row.code,
    s.name = row.name,
    s.capacity = toInteger(row.capacity),
    s.card_terminal = toBoolean(row.card_terminal),
    s.location = point({latitude: toFloat(row.lat), longitude: toFloat(row.lon)});
MATCH (s:Station) RETURN count(s) AS stations;

// --- Part 2.3 Areas (complete the blanks): area = station code without its last 3 digits
// MATCH (s:Station)
// WITH s, toInteger(left(s.code, size(s.code) - ___)) AS area
// MERGE (a:Area {code: ___})
//   ON CREATE SET a.name = CASE WHEN area <= 20 THEN 'Paris ' + toString(area) ELSE 'Suburb sector ' + toString(area) END
// MERGE (s)-[:___]->(a);

// --- Part 2.4 Trips (complete the blanks): one TRIP relationship per CSV row, in batches
// // Guard (given, lab-authoring rule 13): refuses when 2.2 was not run or the trips are already loaded
// MATCH (s:Station) WITH count(s) AS stations
// OPTIONAL MATCH ()-[t:TRIP]->() WITH stations, count(t) AS trips
// CALL apoc.util.validate(stations = 0, 'REFUSED: no :Station yet. Run 2.1 (constraints) then 2.2 (stations) first, then this load', [])
// CALL apoc.util.validate(trips > 0, 'REFUSED: %d TRIP relationships are already loaded; a second load doubles them. Delete them first: MATCH ()-[t:TRIP]->() DELETE t', [trips])
// LOAD CSV WITH HEADERS FROM 'file:///trips.csv' AS row
// CALL (row) {
//   MATCH (a:Station {station_id: toInteger(row.start_station_id)})
//   MATCH (b:Station {station_id: ___})
//   CREATE (a)-[:TRIP {
//     trip_id: toInteger(row.trip_id),
//     started_at: datetime(row.started_at),
//     ended_at: ___,
//     minutes: duration.inSeconds(datetime(row.started_at), datetime(row.ended_at)).seconds / 60.0,
//     bike_type: row.bike_type
//   }]->(b)
// } IN TRANSACTIONS OF 10000 ROWS;

// --- Part 2.5 Check the load (write it): how many TRIP relationships? which CSV rows were not loaded, and why?

// --- Part 2.6 NEAR (given): stations at most 400 m apart, one relationship per pair
// // Guard (given, lab-authoring rule 13): refuses when 2.2 was not run or NEAR already exists
// MATCH (s:Station) WITH count(s) AS stations
// OPTIONAL MATCH ()-[n:NEAR]->() WITH stations, count(n) AS near
// CALL apoc.util.validate(stations = 0, 'REFUSED: no :Station yet. Run 2.1 (constraints) then 2.2 (stations) first, then this load', [])
// CALL apoc.util.validate(near > 0, 'REFUSED: %d NEAR relationships already exist; a second load doubles them. Delete them first: MATCH ()-[n:NEAR]->() DELETE n', [near])
// MATCH (a:Station), (b:Station)
// WHERE a.station_id < b.station_id AND point.distance(a.location, b.location) <= 400
// CREATE (a)-[:NEAR {meters: round(point.distance(a.location, b.location))}]->(b);

// --- Part 2.7 FLOW (write it): one FLOW {trips, avg_minutes} per (origin, destination) pair, origin <> destination

// --- Part 3 Pattern matching and aggregation (write 3.1 to 3.8)

// --- Part 4 Paths (write 4.1 to 4.5)

// --- Part 5 Graph Data Science (write 5.1 to 5.6)

// --- Part 6 Indexes and PROFILE (write 6.1 to 6.6)

// --- Part 8 Creativity: your team's model, load and three queries
