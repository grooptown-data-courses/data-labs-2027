# My queries for the ELK lab: the FALLBACK file of the checker (python student/check.py).
#
# Easiest way (no copy-paste): work in the Kibana Console (http://localhost:5601/app/dev_tools#/console).
#   Once: Import requests > student/console_start.txt (same ### headers as here). Before each check: Export requests.
#   The checker reads the NEWEST of this file and ~/Downloads/console_export*.txt, and says which one it read.
# Fallback (export not possible, or your browser saves elsewhere): paste here, UNDER each ### header, the request you
# ran in the Console: the request line (GET ... / POST ...) and its JSON body. Or: python student/check.py 2 --queries FILE
# Then run, from the lab folder:   python student/check.py 2      (or 4, 6, A: the episode you are in)
# The checker runs your request (read-only: searches, counts, ES|QL only) and compares the result with the
# reference values computed on the lab dataset. Keep the ### lines; an empty section = "not done yet".
# Several requests under one header are fine (4.1 may be two requests); `filter_path` and `format=txt`
# are ignored by the checker, so you can paste the request exactly as you ran it.

### 2.1a  match "republique" on name.std

# example of a filled section (another request, complete: the request line, then the whole JSON body, without the "# "):
# GET velib-stations/_search
# {
#   "size": 3,
#   "query": { "match_all": {} }
# }


### 2.1b  match "republique" on name


### 2.2  the URI search name:gare written in the Query DSL


### 2.3  gare AND >= 40 docks, biggest first (text in must, number in filter)


### 2.4a  term on name


### 2.4b  term on name.keyword


### 2.5  5 stations closest to Notre-Dame within 500 m, nearest first, distance in metres


### 2.6  _explain of station 1063984816 for "gare nord"


### Episode-3  ingest pipeline, enrich, data stream, ILM
# Build requests: the checker reads what they built from your cluster (python student/check.py 3).
# Order: 3.1 -> 3.2 -> 3.3a -> 3.3b -> 3.3c -> 3.5 -> 3.6 -> 3.7. Replace every ___ (LAB.md says what goes there).

### 3.1  reference index velib-station-ref (PUT first; then, in the terminal: python student/load_data.py station-ref)
PUT velib-station-ref
{
  "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "station_id":     { "type": "___" },
      "station_code":   { "type": "keyword" },
      "name":           { "type": "text", "fields": { "keyword": { "type": "keyword" } } },
      "location":       { "type": "___" },
      "capacity":       { "type": "___" },
      "rental_methods": { "type": "keyword" }
    }
  }
}


### 3.2  enrich policy velib-station-ref-policy, then _execute it
PUT _enrich/policy/velib-station-ref-policy
{
  "match": {
    "indices": "velib-station-ref",
    "match_field": "___",
    "enrich_fields": ["name", "location", "capacity"]
  }
}

POST _enrich/policy/velib-station-ref-policy/_execute


### 3.3a  pipeline step a: fill the 3 ___ (date poll_ts -> @timestamp, convert station_id -> string), run the PUT, then the _simulate
# The rename, remove and flatten script are GIVEN: read them. In 3.3b and 3.3c you add one processor at the END of
# the "processors" list (after the last }, add a comma) and run this PUT again.
PUT _ingest/pipeline/velib-status-clean
{
  "description": "Velib GBFS station_status record -> clean typed document (ELK lab 2027)",
  "processors": [
    { "date":    { "field": "___", "formats": ["UNIX"], "target_field": "___" } },
    { "date":    { "field": "last_reported", "formats": ["UNIX"], "target_field": "last_reported", "ignore_failure": true } },
    { "convert": { "field": "station_id", "type": "___" } },
    { "rename":  { "field": "stationCode", "target_field": "station_code", "ignore_missing": true } },
    { "remove":  { "field": ["numBikesAvailable", "numDocksAvailable", "station_opening_hours", "poll_ts"], "ignore_missing": true } },
    { "script":  {
        "description": "GIVEN: flatten num_bikes_available_types, GBFS 0/1 integers -> booleans",
        "source": """
          if (ctx.num_bikes_available_types != null) {
            for (def t : ctx.num_bikes_available_types) {
              for (def e : t.entrySet()) { ctx['bikes_' + e.getKey()] = e.getValue(); }
            }
            ctx.remove('num_bikes_available_types');
          }
          for (String f : ['is_installed', 'is_renting', 'is_returning']) {
            if (ctx[f] != null) { ctx[f] = ctx[f] == 1; }
          }
        """
    } }
  ],
  "on_failure": [
    { "set": { "field": "error.message", "value": "{{ _ingest.on_failure_message }}" } }
  ]
}

POST _ingest/pipeline/velib-status-clean/_simulate
{
  "docs": [
    { "_source": { "station_id": 1063984816, "num_bikes_available": 5, "numBikesAvailable": 5,
        "num_bikes_available_types": [ { "mechanical": 3 }, { "ebike": 2 } ],
        "num_docks_available": 12, "numDocksAvailable": 12, "is_installed": 1, "is_returning": 1, "is_renting": 1,
        "last_reported": 1794812322, "stationCode": "10041", "station_opening_hours": null,
        "poll_ts": 1794812415, "poll_file": "station_status_20261116T080000.json" } }
  ]
}


### 3.3b  pipeline step b: add the enrich processor of LAB.md 3.3b at the END of your PUT above, run the PUT again, then this _simulate
#   { "enrich": { "policy_name": "___", "field": "___", "target_field": "___", "ignore_missing": true } }
POST _ingest/pipeline/velib-status-clean/_simulate
{
  "docs": [
    { "_source": { "station_id": 1063984816, "num_bikes_available": 5, "numBikesAvailable": 5,
        "num_bikes_available_types": [ { "mechanical": 3 }, { "ebike": 2 } ],
        "num_docks_available": 12, "numDocksAvailable": 12, "is_installed": 1, "is_returning": 1, "is_renting": 1,
        "last_reported": 1794812322, "stationCode": "10041", "station_opening_hours": null,
        "poll_ts": 1794812415, "poll_file": "station_status_20261116T080000.json" } }
  ]
}


### 3.3c  pipeline step c: add the quality script of LAB.md 3.3c at the END of your PUT (after enrich), fix its ONE bug, run the PUT again, then this _simulate
# Record 1 = a normal record (5 bikes, 12 docks). Record 2 = -1 bikes at a station missing from velib-station-ref.
POST _ingest/pipeline/velib-status-clean/_simulate
{
  "docs": [
    { "_source": { "station_id": 1063984816, "num_bikes_available": 5, "numBikesAvailable": 5,
        "num_bikes_available_types": [ { "mechanical": 3 }, { "ebike": 2 } ],
        "num_docks_available": 12, "numDocksAvailable": 12, "is_installed": 1, "is_returning": 1, "is_renting": 1,
        "last_reported": 1794812322, "stationCode": "10041", "station_opening_hours": null,
        "poll_ts": 1794812415, "poll_file": "station_status_20261116T080000.json" } },
    { "_source": { "station_id": 102343591, "num_bikes_available": -1,
        "num_bikes_available_types": [ { "mechanical": 0 }, { "ebike": 0 } ],
        "num_docks_available": 20, "is_installed": 1, "is_returning": 1, "is_renting": 0,
        "last_reported": 1794812322, "poll_ts": 1794812415, "poll_file": "demo.json" } }
  ]
}


### 3.5  ILM policy velib-status-ilm: rollover at 7d or 10gb, delete at 90d
PUT _ilm/policy/velib-status-ilm
{
  "policy": {
    "phases": {
      "hot":    { "actions": { "rollover": { "max_age": "___", "max_primary_shard_size": "___" } } },
      "delete": { "min_age": "___", "actions": { "delete": {} } }
    }
  }
}


### 3.6  index template velib-status: data stream + pipeline + ILM + strict mapping of the CLEANED document
PUT _index_template/velib-status
{
  "index_patterns": ["___"],
  "data_stream": {},
  "priority": 500,
  "template": {
    "settings": {
      "number_of_shards": 1,
      "number_of_replicas": 0,
      "index.lifecycle.name": "___",
      "index.default_pipeline": "___"
    },
    "mappings": {
      "dynamic": "strict",
      "properties": {
        "@timestamp":          { "type": "___" },
        "last_reported":       { "type": "date" },
        "station_id":          { "type": "___" },
        "station_code":        { "type": "keyword" },
        "num_bikes_available": { "type": "integer" },
        "num_docks_available": { "type": "integer" },
        "bikes_mechanical":    { "type": "integer" },
        "bikes_ebike":         { "type": "integer" },
        "is_installed":        { "type": "boolean" },
        "is_renting":          { "type": "boolean" },
        "is_returning":        { "type": "boolean" },
        "fill_rate":           { "type": "___" },
        "quality_flags":       { "type": "___" },
        "is_valid":            { "type": "___" },
        "poll_file":           { "type": "keyword" },
        "station": { "properties": {
          "station_id": { "type": "keyword" },
          "name":       { "type": "text", "fields": { "keyword": { "type": "keyword" } } },
          "location":   { "type": "geo_point" },
          "capacity":   { "type": "integer" }
        } },
        "error": { "properties": { "message": { "type": "text" } } }
      }
    }
  }
}


### 3.7  after: python student/load_data.py status (only when check.py 3 shows 3.3a-3.6 all ✓)
# Fixed your pipeline after loading? DELETE _data_stream/velib-status, then load again (the template stays).
# "velib-status is a plain index"? DELETE velib-status, then load again.
GET _data_stream/velib-status

GET velib-status/_search
{ "size": 1, "query": { "term": { "station_id": "1063984816" } }, "sort": [ { "@timestamp": "asc" } ] }

### 4.1  records per quality_flags value and per is_valid


### 4.2  average fill_rate per hour, Monday 16 Nov, Paris time


### 4.3  top 5 stations most often empty


### 4.4  percentiles 5/50/95 of fill_rate + cardinality of station_id (valid records)


### 4.5a  ES|QL: 4.3 rewritten (top 5 empty share, with TO_DOUBLE)


### 4.5b  ES|QL: hour of the day (Paris) with the highest share of empty stations


### 4.5c-1  create the lookup index velib-station-lookup + _reindex (read from your cluster, not run by the checker)


### 4.5c  ES|QL: LOOKUP JOIN the unknown stations with velib-station-lookup (the checker runs the last query here)


### 6.2a  "batteries drained" on text


### 6.2b  "batteries drained" on text.en


### 6.3a  "vélos bloqués" with operator and, on text


### 6.3b  "vélos bloqués" with operator and, on text.fr


### 6.4  multi_match on the three fields + filter on a station + highlight + facets, ONE request


### A.4a  (advanced) BM25 multi_match for "vélo bloqué à la borne"


### A.4b  (advanced) semantic query


### A.4c  (advanced) RRF retriever of A.4a + A.4b


### A.5  (advanced) semantic search in ES|QL

