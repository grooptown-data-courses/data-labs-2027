"""YOUR ANSWERS to the questions of the Neo4j lab (student/LAB.md: quiz, decisions, "Think about it").

How: replace each `None` with your answer, save, run   python student/check.py   (from the lab folder, venv active).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 12
  - A NAME, in quotes                        -> "my_index"   (spaces, dashes and case do not matter)
check.py says right / wrong for each id (it never prints the expected answer), with a hint and a %.
The explained answers are in student/ANSWERS.md: open one only after you tried.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part 0 (warm-up quiz)
    # P0.1 In PostgreSQL, all stations within 3 hops of "less than 400 m apart"?
    #    a) a GROUP BY on the distance   b) a recursive CTE (WITH RECURSIVE) with a depth counter and a cycle guard
    #    c) impossible in SQL            d) a window function
    #    → ONE letter in quotes, e.g. "c"
    "P0.1": None,
    # P0.2 What does an index cost?
    #    a) nothing   b) every write must also update it, plus disk and memory   c) it slows down reads   d) a licence
    #    → ONE letter in quotes, e.g. "c"
    "P0.2": None,
    # P0.3 The NoSQL family that treats relationships as first-class data
    #      → one word in quotes, the name of the family (key-value, document, wide-column, ...), e.g. "document"
    "P0.3": None,
    # P0.4 A single-server graph database is...
    #    a) BASE, like every NoSQL store   b) ACID: one server, real transactions; BASE is for partitioned stores
    #    c) neither   d) ACID only for reads
    #    → ONE letter in quotes, e.g. "c"
    "P0.4": None,
    # P0.5 What does the station/status join of the Spark lab cost each time?
    #    a) nothing, it is cached   b) the match is recomputed at every run (hash or sort-merge join over both tables)
    #    c) one disk seek per row   d) a network call per row
    #    → ONE letter in quotes, e.g. "c"
    "P0.5": None,

    # ---------------------------------------------------------------- Part 1 (paper model)
    # Q1.2 Trip as a relationship vs as a (:Trip) node: the advantage of the NODE version
    #    a) it is faster to traverse   b) it uses less memory
    #    c) it can link to more things (a bike, a user, an incident) and be indexed by time   d) none
    #    → ONE letter in quotes, e.g. "a"
    "Q1.2": None,
    # Q1.4 Area: property or node? The lab chooses a node because...
    #    a) properties cannot hold numbers   b) questions TRAVERSE areas (3.5) and compare them to communities (5.6)
    #    c) Neo4j needs one label per digit   d) it saves disk
    #    → ONE letter in quotes, e.g. "c"
    "Q1.4": None,
    # Q1.5 "At most 400 m apart": compute at query time or store NEAR?
    #    a) compute: always fresher   b) store: computing it is a cartesian product (1,526² distances) at every hop
    #    c) neither: use the trips   d) store, because Neo4j cannot compute distances
    #    → ONE letter in quotes, e.g. "c"
    "Q1.5": None,
    # Q1.6 The relational cousin of an aggregated FLOW {trips} relationship
    #      → two words in quotes, the name of a kind of SQL object, e.g. "foreign key"
    "Q1.6": None,

    # ---------------------------------------------------------------- Part 2
    # Q2.5 How do you get the "foreign key" behaviour (fail loudly on a missing station) in Neo4j?
    #    a) Neo4j has foreign keys, turn them on   b) it is impossible
    #    c) check before loading (the 2.5 query on the CSV) or load bad rows apart and report them; MATCH alone drops them
    #    d) use MERGE instead of MATCH for the stations
    #    → ONE letter in quotes, e.g. "a"
    "Q2.5": None,
    # Q2.6 Why a.station_id < b.station_id in the NEAR load?
    #    a) to sort the result   b) one relationship per pair (not two), and no station paired with itself
    #    c) Neo4j cannot compare nodes   d) to use the index
    #    → ONE letter in quotes, e.g. "c"
    "Q2.6": None,

    # ---------------------------------------------------------------- Part 3
    # Q3.5 How many joins does the 3.5 query need in SQL?
    #      → the number of JOINs, a whole number, no quotes, e.g. 12
    "Q3.5": None,

    # ---------------------------------------------------------------- Part 4
    # Q4.1 Who is the 65th station of 4.1?
    #    a) a duplicate station   b) the start station itself: a path may come back to a NODE (never reuses a relationship)
    #    c) a station of another area   d) Hôpital Mondor
    #    → ONE letter in quotes, e.g. "c"
    "Q4.1": None,
    # Q4.1b Paths grow about x10 per hop: what does it say about -[:NEAR*]- with no upper bound?
    #    a) nothing   b) it is faster   c) the number of paths explodes: it may never finish   d) it returns 0 rows
    #    → ONE letter in quotes, e.g. "a"
    "Q4.1b": None,
    # Q4.2 Is the 16-hop path of 4.2 the shortest in meters?
    #    a) yes, always   b) not necessarily: fewest hops != fewest meters (3,330 paths tie at 16 hops, 5,005 to 5,843 m)
    #    c) no, it is always the longest   d) meters do not exist in the graph
    #    → ONE letter in quotes, e.g. "c"
    "Q4.2": None,
    # Q4.4 Why no path to Hôpital Mondor?
    #    a) the name is wrong   b) a timeout   c) the NEAR graph is not connected: no chain of <= 400 m hops reaches it
    #    d) Mondor has no card terminal
    #    → ONE letter in quotes, e.g. "a"
    "Q4.4": None,

    # ---------------------------------------------------------------- Part 5
    # Q5.2 The OTHER station in Hôpital Mondor's component (5.2)
    #      → the station name in quotes, as in its `name` property (accents included), e.g. "Mairie du 12ème"
    "Q5.2": None,
    # Q5.6 The communities look geographic: a discovery about Paris?
    #    a) yes, a fact about Paris   b) mostly how the trips were SIMULATED (short trips likelier): real trips needed
    #    c) a bug of Leiden   d) it depends on randomSeed only
    #    → ONE letter in quotes, e.g. "c"
    "Q5.6": None,

    # ---------------------------------------------------------------- Part 6
    # Q6.1 The name of the index that YOU created in 2.1 (not one that came with a constraint)
    #      → the index name in quotes, as SHOW INDEXES prints it in the `name` column, e.g. "my_index"
    "Q6.1": None,
    # Q6.5 Without an index on name, the SHORTEST 1 query never ends because...
    #    a) Neo4j has a bug   b) the planner estimates many start/end candidates and picks a path ENUMERATION
    #    plan (StatefulShortestPath) instead of the fast bidirectional search   c) the graph is too big for Neo4j
    #    d) the NEAR relationships have no direction
    #    → ONE letter in quotes, e.g. "c"
    "Q6.5": None,
    # Q6.6 The operator (name as in the plan) with the most db hits in the PROFILE of 3.5
    #      → the operator name in quotes, as in the plan, e.g. "NodeIndexSeek"
    "Q6.6": None,

    # ---------------------------------------------------------------- Part 7
    # Q7.3 Why does vector search alone miss the outage and the truncated files?
    #    a) the vectors are too short   b) those facts are in OTHER nodes, upstream in the lineage, whose text shares no
    #    words with the question: only the graph walk reaches them   c) the index is not built   d) a bug of the stub
    #    → ONE letter in quotes, e.g. "c"
    "Q7.3": None,
    # Q7.4 After adding the issue, what did you NOT have to do?
    #    a) run a query   b) retrain or fine-tune a model: the knowledge lives in the graph   c) restart Neo4j   d) nothing
    #    → ONE letter in quotes, e.g. "c"
    "Q7.4": None,
    # Q7.5 With a real embedding model, which part of graphrag.py changes?
    #    a) everything   b) only embed() (and DIM): the vector index, the graph expansion and the prompt stay the same
    #    c) only the prompt   d) the Cypher of EXPAND_QUERY
    #    → ONE letter in quotes, e.g. "c"
    "Q7.5": None,
}
