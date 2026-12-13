"""YOUR ANSWERS to the 🤔 questions of the MongoDB lab (student/LAB.md, ids W1 ... Q5.4).

How: replace each `None` with your answer, save, run   python3 student/check.py   (from the lab folder).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 1234
  - A NAME, in quotes, spelt as MongoDB prints it -> "station_id_1"
check.py says right / wrong for each id (it never prints the expected answer), with a hint and a %.
The explained answers are in student/ANSWERS.md: open one only after you tried.
★ = optional (stretch), counted apart.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Warm-up quiz (session 8)
    # W1 During a network partition, a CP system gives up...
    #    a) consistency   b) availability: some requests get an error or wait   c) partition tolerance   d) durability
    #    → ONE letter in quotes, e.g. "c"
    "W1": None,
    # W2 PEOPLE + CAR tables -> one JSON document. Benefit / cost?
    #    a) faster writes / no cost   b) one read returns the person with the cars (no join) / car data repeated and
    #    harder to update or query on its own   c) less storage / slower reads   d) stronger consistency / no index possible
    #    → ONE letter in quotes, e.g. "c"
    "W2": None,
    # W3 N = 3, W = 2, R = 1: can a read return a stale value?
    #    a) no, W > N/2   b) yes: R + W = 3 is not > N, the one node read may be the one that missed the write
    #    c) no, R is always fresh   d) only if a node crashes
    #    → ONE letter in quotes, e.g. "c"
    "W3": None,

    # ---------------------------------------------------------------- Part 1
    # Q1.1a Why is station_id a Long?
    #    a) MongoDB stores every number as Long   b) the loader made a mistake
    #    c) its largest value does not fit in a 32-bit int (max 2 147 483 647)   d) Long is faster to index
    #    → ONE letter in quotes, e.g. "a"
    "Q1.1a": None,
    # Q1.1b polled_at 2026-11-15T23:00:24Z in the file ...20261116T000000.json: a bug?
    #    a) yes, the clock of the feed is wrong   b) no: MongoDB stores dates in UTC, the file name is Paris time (UTC+1)
    #    c) yes, the loader shifted the dates   d) no, the file was renamed later
    #    → ONE letter in quotes, e.g. "c"
    "Q1.1b": None,
    # Q1.1c Why reshape [{"mechanical": 18}, {"ebike": 9}] into [{type, count}]?
    #    a) to save space   b) MongoDB refuses keys that are words
    #    c) with fixed field names one query works for any type: {type: 'ebike', count: {$gte: 5}} (+ one index)
    #    d) to sort the array
    #    → ONE letter in quotes, e.g. "a"
    "Q1.1c": None,
    # Q1.3 Your three results of 1.3, in order, as a string "x,y,z" (each 0 or 1)
    #      → your three results of 1.3 as 0 or 1, in order, separated by commas, in quotes, e.g. "0,0,1"
    "Q1.3": None,
    # Q1.4 The number given by the dotted-path query (b) of 1.4
    #      → the count returned by query (b), a whole number, no quotes, e.g. 1234
    "Q1.4": None,
    # Q1.4b Which documents does (b) match wrongly?
    #    a) stations without e-bikes at all   b) documents of another poll
    #    c) stations with < 5 e-bikes but >= 5 mechanical bikes: 'type' and 'count' are matched on DIFFERENT elements
    #    d) none: (b) is right and (a) is wrong
    #    → ONE letter in quotes, e.g. "a"
    "Q1.4b": None,
    # Q1.6 Why longitude first in GeoJSON coordinates?
    #    a) it is the x axis: GeoJSON is [x, y] = [lon, lat]   b) alphabetical order   c) MongoDB accepts both orders
    #    d) Paris is east of Greenwich
    #    → ONE letter in quotes, e.g. "c"
    "Q1.6": None,

    # ---------------------------------------------------------------- Part 2
    # Q2.1 Without the timezone option, the hours...
    #    a) do not change   b) are UTC, one hour behind Paris in November: the morning peak shows at 8 instead of 9
    #    c) become minutes   d) are rounded to the day
    #    → ONE letter in quotes, e.g. "c"
    "Q2.1": None,
    # Q2.2 Where do the duplicates come from? (look at example_files)
    #    a) the loader read each file twice   b) a `..._retry.json` file: the feed re-sent the same poll
    #    c) two stations share an id   d) the time zone change
    #    → ONE letter in quotes, e.g. "c"
    "Q2.2": None,
    # Q2.3a Why group BEFORE the $lookup?
    #    a) $lookup needs a $group first   b) 200 lookups instead of 114 000: same answer, far less work
    #    c) to remove the duplicates   d) to sort the stations
    #    → ONE letter in quotes, e.g. "c"
    "Q2.3a": None,
    # Q2.3b Which $unwind option keeps the orphans (documents whose `ref` array is empty)?
    #       → the option name in quotes, spelt exactly as in the docs (camelCase, no $), e.g. "allowDiskUse"
    "Q2.3b": None,
    # Q2.5 ★ What does $bucketAuto optimise?
    #    a) the boundaries are round numbers   b) buckets with about the same number of documents
    #    c) the speed of the query   d) buckets of the same width
    #    → ONE letter in quotes, e.g. "c"
    "Q2.5": None,
    # Q2.6 What is the first $group (by station and poll time) for?
    #    a) sorting   b) the retry duplicates: without it, a duplicated poll gives prev = bikes of the same poll and
    #    shifts the window by one   c) it is needed by $setWindowFields   d) to remove the orphans
    #    → ONE letter in quotes, e.g. "c"
    "Q2.6": None,
    # Q2.7 ★ A station at 0% usable all day long is mostly...
    #    a) a bug of the pipeline   b) a real state of the feed (station not renting / returning, or always empty):
    #    check is_renting, bikes and docks of its polls before calling it a data problem   c) a time zone problem
    #    d) caused by the duplicates
    #    → ONE letter in quotes, e.g. "c"
    "Q2.7": None,

    # ---------------------------------------------------------------- Part 3
    # Q3.2 Which index does the planner pick WITHOUT a hint for 3.2?
    #      → the index name in quotes, as explain() shows it in `indexName`, e.g. "station_id_1"
    "Q3.2": None,
    # Q3.2b The ESR rule says the fields of a compound index come in the order...
    #    a) Range, Sort, Equality   b) Equality, Sort, Range   c) alphabetical   d) most selective first, always
    #    → ONE letter in quotes, e.g. "c"
    "Q3.2b": None,
    # Q3.3 Why can the partial index not serve num_bikes_available: 1?
    #    a) it is too small   b) it only holds the documents with num_bikes_available = 0: using it would miss rows
    #    c) partial indexes cannot be used with sort   d) a hint is needed
    #    → ONE letter in quotes, e.g. "c"
    "Q3.3": None,
    # Q3.4 The error code of the failed unique index / duplicate insert
    #      → the numeric error code, digits only, no quotes, e.g. 50
    "Q3.4": None,
    # Q3.5 Why 2 minutes and not 30 seconds before the TTL deletion?
    #    a) the clock of the container is late   b) a background task removes expired documents every 60 s
    #    c) 30 s is rounded to 2 min   d) TTL needs a replica set
    #    → ONE letter in quotes, e.g. "c"
    "Q3.5": None,
    # Q3.6 Why metres and not degrees with $near / $geoNear on a 2dsphere index?
    #    a) GeoJSON points on a sphere: distances are computed on the Earth, in metres   b) Paris uses metres
    #    c) degrees are not allowed in JSON   d) $maxDistance is always in km
    #    → ONE letter in quotes, e.g. "c"
    "Q3.6": None,

    # ---------------------------------------------------------------- Part 4
    # Q4.1 One good case for EMBEDDING in this domain
    #    a) all the polls of a station   b) the bike_types array or the comments of one report: small, bounded,
    #    always read with their parent   c) the stations inside each poll   d) none, always reference
    #    → ONE letter in quotes, e.g. "c"
    "Q4.1": None,
    # Q4.4 What do you lose with the bucket pattern and the time-series collection?
    #    a) nothing   b) the aggregation pipeline
    #    c) easy single-measure updates/deletes and per-measure unique constraints (a measure is inside a bucket)
    #    d) the indexes on time
    #    → ONE letter in quotes, e.g. "a"
    "Q4.4": None,
    # Q4.5 The error code of an insert refused by the validator
    #      → the numeric error code, digits only, no quotes, e.g. 50
    "Q4.5": None,

    # ---------------------------------------------------------------- Part 5
    # Q5.1 The trip inserted before the error of the aborted rental: where is it?
    #    a) in trips   b) nowhere: the abort rolled back every write of the transaction   c) in the oplog only
    #    d) in a dead-letter collection
    #    → ONE letter in quotes, e.g. "c"
    "Q5.1": None,
    # Q5.2 A write-concern error means...
    #    a) the write was rolled back   b) the write was not done
    #    c) the write may be done but was not acknowledged by enough nodes: check / retry with an idempotent write
    #    d) the shell is broken
    #    → ONE letter in quotes, e.g. "a"
    "Q5.2": None,
    # Q5.4 Kafka words for: resume token / oplog window / watch() filter
    #    a) offset / retention / consumer-side filtering   b) partition / topic / broker
    #    c) key / compaction / producer   d) offset / partition / schema registry
    #    → ONE letter in quotes, e.g. "c"
    "Q5.4": None,
}
