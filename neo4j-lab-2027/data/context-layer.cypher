// Context layer of the (teaching) Vélib' data platform: the datasets, jobs, owners, glossary and known issues
// of the course's own labs (PySpark lab -> Kafka lab -> Structured Streaming lab -> this Neo4j lab).
// A small knowledge graph that an AI agent can query before it answers a question about the data.
// Teams and contacts are FICTIONAL. Run once:  python tools/run_cypher.py data/context-layer.cypher
// Every node that carries a `text` gets the extra label :Searchable (graphrag.py embeds that text).

MATCH (n:Searchable) DETACH DELETE n;

// --- Domains, teams (owners), policies
CREATE (mob:Domain:Searchable {name: 'Mobility', text: 'Mobility domain: bike sharing stations, station status, trips and rebalancing.'})
CREATE (ops:Domain:Searchable {name: 'Operations', text: 'Operations domain: field teams, rebalancing trucks and repairs of docks and bikes.'})
CREATE (tMob:Team:Searchable {name: 'Mobility data team', contact: 'mobility-data@example.org', text: 'Mobility data team owns the station feed ingestion, the formatted station status and the trip graph.'})
CREATE (tOps:Team:Searchable {name: 'Ops analytics team', contact: 'ops-analytics@example.org', text: 'Ops analytics team owns the hourly aggregates, the empty-station episodes and the rebalancing dashboard.'})
CREATE (tPlat:Team:Searchable {name: 'Platform team', contact: 'platform@example.org', text: 'Platform team runs Kafka, Spark and Neo4j and the streaming alert job.'})
CREATE (tMob)-[:PART_OF]->(mob), (tOps)-[:PART_OF]->(ops), (tPlat)-[:PART_OF]->(mob)
CREATE (pRet:Policy:Searchable {name: 'Raw retention 90 days', text: 'Policy: raw feed files are kept 90 days, then deleted; formatted and aggregated layers are kept 2 years.'})
CREATE (pPii:Policy:Searchable {name: 'No personal data in trips', text: 'Policy: trip records must not contain any rider identifier; trips are anonymous by design.'})

// --- Datasets along the layers raw -> fmt -> agg, plus the stream and the graph
CREATE (rawStatus:Dataset:Searchable {name: 'raw.station_status', layer: 'raw', format: 'JSON (GBFS)', freshness: 'every 5 minutes',
  text: 'Raw station status feed: one JSON file per poll every 5 minutes, bikes and docks available per station, as published by the operator.'})
CREATE (rawInfo:Dataset:Searchable {name: 'raw.station_information', layer: 'raw', format: 'JSON (GBFS)', freshness: 'daily',
  text: 'Raw station information: station list with name, coordinates and capacity, refreshed daily.'})
CREATE (fmtStatus:Dataset:Searchable {name: 'fmt.station_status', layer: 'fmt', format: 'Parquet, partitioned by date', freshness: 'hourly batch',
  text: 'Formatted station status: deduplicated, validated polls joined with the station list, one row per station and poll.'})
CREATE (aggHourly:Dataset:Searchable {name: 'agg.station_hourly', layer: 'agg', format: 'Parquet', freshness: 'hourly batch',
  text: 'Hourly aggregate per station: share of time empty and full, average bikes available.'})
CREATE (aggEpisodes:Dataset:Searchable {name: 'agg.empty_station_episodes', layer: 'agg', format: 'Parquet', freshness: 'hourly batch',
  text: 'Empty station episodes: start, end and duration of every period during which a station had no bike.'})
CREATE (topic:Dataset:Searchable {name: 'kafka.velib-stations', layer: 'stream', format: 'Kafka topic (JSON)', freshness: 'real time',
  text: 'Kafka topic velib-stations: the station status polls replayed or streamed as events.'})
CREATE (alerts:Dataset:Searchable {name: 'stream.empty_station_alerts', layer: 'stream', format: 'Kafka topic', freshness: 'real time',
  text: 'Streaming alerts raised when a station becomes empty, computed by Spark Structured Streaming.'})
CREATE (trips:Dataset:Searchable {name: 'graph.trips', layer: 'agg', format: 'Neo4j graph', freshness: 'daily',
  text: 'Trip graph in Neo4j: stations, trips, walking neighbours and trip flows, used for network analysis.'})
CREATE (dash:Dashboard:Searchable {name: 'Rebalancing dashboard', tool: 'Kibana',
  text: 'Rebalancing dashboard used every morning by the operations managers to plan the trucks.'})

CREATE (fmtStatus)-[:DERIVED_FROM]->(rawStatus), (fmtStatus)-[:DERIVED_FROM]->(rawInfo),
       (aggHourly)-[:DERIVED_FROM]->(fmtStatus), (aggEpisodes)-[:DERIVED_FROM]->(fmtStatus),
       (topic)-[:DERIVED_FROM]->(rawStatus), (alerts)-[:DERIVED_FROM]->(topic),
       (trips)-[:DERIVED_FROM]->(rawInfo)
CREATE (dash)-[:USES]->(aggEpisodes), (dash)-[:USES]->(alerts)
CREATE (rawStatus)-[:OWNED_BY]->(tMob), (rawInfo)-[:OWNED_BY]->(tMob), (fmtStatus)-[:OWNED_BY]->(tMob), (trips)-[:OWNED_BY]->(tMob),
       (aggHourly)-[:OWNED_BY]->(tOps), (aggEpisodes)-[:OWNED_BY]->(tOps), (dash)-[:OWNED_BY]->(tOps),
       (topic)-[:OWNED_BY]->(tPlat), (alerts)-[:OWNED_BY]->(tPlat)
CREATE (rawStatus)-[:GOVERNED_BY]->(pRet), (rawInfo)-[:GOVERNED_BY]->(pRet), (trips)-[:GOVERNED_BY]->(pPii)

// --- Jobs (processes) that read and write the datasets
CREATE (j1:Job:Searchable {name: 'part1_raw_to_fmt', tool: 'PySpark', text: 'PySpark job raw to fmt: reads the raw polls, removes duplicates, validates values, writes Parquet.'})
CREATE (j2:Job:Searchable {name: 'part2_fmt_to_agg', tool: 'PySpark', text: 'PySpark job fmt to agg: hourly aggregates and empty-station episodes with window functions.'})
CREATE (j3:Job:Searchable {name: 'replay_producer', tool: 'Kafka', text: 'Kafka producer that replays the raw polls in time order into the velib-stations topic.'})
CREATE (j4:Job:Searchable {name: 'empty_station_alert_stream', tool: 'Spark Structured Streaming', text: 'Streaming job that reads velib-stations and emits empty-station alerts.'})
CREATE (j1)-[:READS]->(rawStatus), (j1)-[:READS]->(rawInfo), (j1)-[:WRITES]->(fmtStatus),
       (j2)-[:READS]->(fmtStatus), (j2)-[:WRITES]->(aggHourly), (j2)-[:WRITES]->(aggEpisodes),
       (j3)-[:READS]->(rawStatus), (j3)-[:WRITES]->(topic),
       (j4)-[:READS]->(topic), (j4)-[:WRITES]->(alerts)

// --- Columns and the business glossary
CREATE (cBikes:Column:Searchable {name: 'num_bikes_available', type: 'int', text: 'Column num_bikes_available: number of bikes ready to rent at the station at poll time.'})
CREATE (cDocks:Column:Searchable {name: 'num_docks_available', type: 'int', text: 'Column num_docks_available: number of free docks where a bike can be returned.'})
CREATE (cCap:Column:Searchable {name: 'capacity', type: 'int', text: 'Column capacity: total number of docks of the station.'})
CREATE (gEmpty:Term:Searchable {name: 'empty station', text: 'Glossary: an empty station is a station with zero bikes available while it is renting; it cannot serve a rider.'})
CREATE (gFull:Term:Searchable {name: 'full station', text: 'Glossary: a full station has zero free docks; a rider cannot return a bike there.'})
CREATE (gReb:Term:Searchable {name: 'rebalancing', text: 'Glossary: rebalancing means moving bikes by truck from full stations to empty ones.'})
CREATE (rawStatus)-[:HAS_COLUMN]->(cBikes), (rawStatus)-[:HAS_COLUMN]->(cDocks), (rawInfo)-[:HAS_COLUMN]->(cCap),
       (fmtStatus)-[:HAS_COLUMN]->(cBikes), (fmtStatus)-[:HAS_COLUMN]->(cDocks), (fmtStatus)-[:HAS_COLUMN]->(cCap)
CREATE (cBikes)-[:MEANS]->(gEmpty), (cDocks)-[:MEANS]->(gFull), (aggEpisodes)-[:ABOUT]->(gEmpty), (dash)-[:ABOUT]->(gReb)

// --- Known data-quality issues (from the PySpark lab data card)
CREATE (i1:Issue:Searchable {title: 'Feed outage 17/11 02:10-03:25', status: 'open',
  text: 'Issue: the station status feed was down on 17 November from 02:10 to 03:25, 16 polls are missing.'})
CREATE (i2:Issue:Searchable {title: 'Two truncated JSON files', status: 'open',
  text: 'Issue: two raw poll files are truncated JSON and cannot be parsed.'})
CREATE (i3:Issue:Searchable {title: 'Orphan stations', status: 'known',
  text: 'Issue: two stations appear in the status feed but not in the station list (orphans).'})
CREATE (rawStatus)-[:HAS_ISSUE]->(i1), (rawStatus)-[:HAS_ISSUE]->(i2), (fmtStatus)-[:HAS_ISSUE]->(i3);

MATCH (n:Searchable)
RETURN [l IN labels(n) WHERE l <> 'Searchable'][0] AS kind, count(*) AS nodes ORDER BY nodes DESC, kind;
