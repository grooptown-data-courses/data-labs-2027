"""YOUR SHORT ANSWERS to the questions Q1-Q16 of LAB.md, for the self-check.

How: replace each `None` with your answer, save, run   python tools/check.py   (from student/, venv active).
  - a number           -> 4
  - a multiple choice  -> the letter, in quotes: "b"
  - a name             -> in quotes: "timestamp"
check.py says right / wrong per id (it never prints the expected answer), with a hint and a %.
The full explanation of each question still goes in your project REPORT, in your own words:
these ids only check the key fact of each question.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part 1.1 RDDs
    # Q1   How many jobs ran after parallelize / map / filter (before collect)?                (a number)
    "Q1": None,
    # Q2   How many tasks did the stage of big_ones.collect() run?                              (a number)
    "Q2": None,
    # Q2b  Why only ONE stage for a map followed by a filter?
    #      a) Spark merges every operation into one stage   b) map and filter are narrow: each output partition
    #      needs one input partition, so they are pipelined, no shuffle   c) the data is too small   d) local mode
    "Q2b": None,
    # Q3   How many stages does the takeOrdered job of the word count have?                     (a number)
    "Q3": None,
    # Q3b  The most frequent word in Paris station names                                        (a word)
    "Q3b": None,

    # ---------------------------------------------------------------- Part 1.2 DataFrames, UDF
    # Q4   The Spark type of fetched_at                                                         (a name)
    "Q4": None,
    # Q4b  getNumPartitions() of the StationStatus scan                                         (a number)
    "Q4b": None,
    # Q5   Rows on 2026-11-16                                                                    (a number)
    "Q5": None,
    # Q5b  Polls on 2026-11-16                                                                   (a number)
    "Q5b": None,
    # Q6a  Why can Spark push the Column filter into the Parquet reader and not the UDF?
    #      a) UDFs are slower   b) Catalyst cannot look inside a Python function, so it cannot translate it into
    #      a Parquet predicate   c) Parquet has no filters   d) the UDF returns a boolean
    "Q6a": None,
    # Q6b  The fastest of the four timings                                                      (a name: "Python UDF",
    #      "Arrow UDF", "pandas UDF" or "Column")
    "Q6b": None,
    # Q6c  What do Arrow / pandas UDFs change in the trip to Python?
    #      a) nothing   b) the rows no longer leave the JVM
    #      c) columnar batches instead of pickling row by row; the data still leaves the JVM and is still not pushed down
    #      d) they run on the GPU
    "Q6c": None,

    # ---------------------------------------------------------------- Part 1.3 Spark SQL
    # Q7   COUNT(DISTINCT station_id, fetched_at)                                               (a number)
    "Q7": None,
    # Q8   station_id of the 2nd row of "the 5 stations most often empty"                       (a number)
    "Q8": None,

    # ---------------------------------------------------------------- Part 1.4 shuffles and caching
    # Q9   How many Exchange operators in the plan of by_hour?                                  (a number)
    "Q9": None,
    # Q10  What does AQEShuffleRead coalesced mean?
    #      a) the shuffle was skipped   b) AQE measured the real shuffle output and merged the 200 tiny partitions
    #      into 1 or 2 tasks   c) the data was cached   d) a broadcast join was chosen
    "Q10": None,
    # Q11  Why is the 3rd count (just after cache()) the slowest?
    #      a) the cache is cold on disk   b) it computes the result AND stores every partition in memory
    #      c) Java garbage collection   d) cache() runs a second job afterwards
    "Q11": None,

    # ---------------------------------------------------------------- Part 1.5 one optimisation
    # Q12  The join operator in the AFTER plan                                                  (a name)
    "Q12": None,
    # Q12b The default spark.sql.autoBroadcastJoinThreshold, in MB                              (a number)
    "Q12b": None,
    # Q13  Which kind of join keeps station 102343591?                                          (a name: inner, left,
    #      right, cross...)
    "Q13": None,

    # ---------------------------------------------------------------- Part 2.3 Spark SQL on usage
    # Q14  Stations empty more than 15% of the time on BOTH days: how many?                     (a number)
    "Q14": None,
    # Q15  The emptiest hour (0-23) of 2026-11-16                                               (a number)
    "Q15": None,
    # Q16  Stations unknown to the reference file, per day                                       (a number)
    "Q16": None,
}
