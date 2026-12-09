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

# example of a filled section (replace it with your own request):
# GET velib-stations/_search
# { "query": { "match": { "name.std": "..." } } }


### 2.1b  match "republique" on name


### 2.2  the URI search name:gare written in the Query DSL


### 2.3  gare AND >= 40 docks, biggest first (text in must, number in filter)


### 2.4a  term on name


### 2.4b  term on name.keyword


### 2.5  5 stations closest to Notre-Dame within 500 m, nearest first, distance in metres


### 2.6  _explain of station 1063984816 for "gare nord"


### 4.1  records per quality_flags value and per is_valid


### 4.2  average fill_rate per hour, Monday 16 Nov, Paris time


### 4.3  top 5 stations most often empty


### 4.4  percentiles 5/50/95 of fill_rate + cardinality of station_id (valid records)


### 4.5a  ES|QL: 4.3 rewritten (top 5 empty share, with TO_DOUBLE)


### 4.5b  ES|QL: hour of the day (Paris) with the highest share of empty stations


### 4.5c  ES|QL: LOOKUP JOIN the unknown stations with velib-station-lookup


### 6.2a  "batteries drained" on text


### 6.2b  "batteries drained" on text.en


### 6.3a  "vélos bloqués" with operator and, on text


### 6.3b  "vélos bloqués" with operator and, on text.fr


### 6.4  multi_match on the three fields + filter on a station + highlight + facets, ONE request


### A.4a  (advanced) BM25 multi_match for "vélo bloqué à la borne"


### A.4b  (advanced) semantic query


### A.4c  (advanced) RRF retriever of A.4a + A.4b


### A.5  (advanced) semantic search in ES|QL

