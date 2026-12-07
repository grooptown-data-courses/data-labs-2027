"""YOUR ANSWERS to the questions of the dbt lab (LAB.md, ids Q1.1 ... Q4.4b).

How: replace each `None` below with your answer, save, then run  python ../check.py  (from velib_dbt/).
  - a number           -> 2400
  - a multiple choice  -> the letter, in quotes: "c"
  - a command          -> in quotes: "dbt run --select my_model"
check.py says right or wrong for each id (it does not give the answer away), with a hint and a %.
The explained answers are in ANSWERS.md: open one only after you tried.
Part 3: answer Q3B only if you chose option B. Part 4: ISEP, or Rodez groups that finished Part 3.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part 1 (worked example)
    # Q1.1 (step 1.1) Why is it reasonable for staging models to be VIEWS and marts to be TABLES?
    #      a) a view is always faster to query than a table
    #      b) staging is cheap to recompute and always shows the latest landing data; marts are read many
    #         times by dashboards, so they are computed once and stored
    #      c) dbt cannot build a table on top of a source
    #      d) a table cannot be tested, a view can
    "Q1.1": None,
    # Q1.2 (steps 1.2-1.3) Predict first, write your guess on paper. Then, after `dbt build --select staging`:
    #      how many rows did the uniqueness test on the source flag (the N of "WARN N")?          (a number)
    "Q1.2": None,
    # Q1.4 (step 1.4) Which dbt command runs ONLY the tests of the staging models, without rebuilding them?
    #                                                                                            (a command)
    "Q1.4": None,
    # Q1.6a (step 1.6, DuckDB UI) In stg_station_status, what is the SMALLEST value of `bikes`?  (a number)
    "Q1.6a": None,
    # Q1.6b (step 1.6, DuckDB UI) In dim_stations, what is the LARGEST station capacity?        (a number)
    "Q1.6b": None,

    # ---------------------------------------------------------------- Part 2 (business rules and marts)
    # Q2.3a (step 2.3, sabotage `where true`) The relationships test on fct_station_status.station_id fails:
    #       how many rows does it report (the N of "FAIL N")?                                    (a number)
    "Q2.3a": None,
    # Q2.3b (step 2.3) Would it have been better to discover this bug in a dashboard?
    #       a) yes: a dashboard shows the problem to more people, so it gets fixed faster
    #       b) it makes no difference where a bug is found
    #       c) no: a test costs seconds and stops the bad data before anyone reads it; a wrong number found in
    #          a meeting costs trust, the decisions already taken on it, and hours to trace it back
    #       d) tests only pay off on small tables
    "Q2.3b": None,
    # Q2.5a (step 2.5) At which hour of the day is the network most often empty?        (a number, 0 to 23)
    "Q2.5a": None,
    # Q2.5b (step 2.5) Why then (and again around 20:00-21:00)?
    #       a) commuters take bikes at the same time and in the same places (near homes in the morning, near
    #          offices and outings in the evening), faster than the rebalancing trucks refill those stations
    #       b) the operator empties the stations for maintenance at those hours
    #       c) the feed is down at those hours, so stations look empty
    #       d) bikes are charged at those hours, so they are not available
    "Q2.5b": None,

    # ---------------------------------------------------------------- Part 3 (open task, option B only)
    # Q3B Where do the 3 holes of your warn_feed_gaps test come from (10.0, 85.0 and 9.9 minutes)?
    #     a) dbt lost the polls while removing the duplicates in staging
    #     b) the two holes of about 10 minutes = the 2 unreadable files skipped on Day 1 (one missing poll
    #        each); the 85-minute hole = a real outage of the feed
    #     c) the change between summer and winter time
    #     d) the 2,400 duplicated rows of the retry files
    "Q3B": None,

    # ---------------------------------------------------------------- Part 4 (production patterns)
    # Q4.1a Which 2,400 polls did live_polls_naive miss, and why?
    #       a) the duplicated polls of the 16 Nov 23:40 retry file: append refused them
    #       b) the polls of the station removed in batch 3
    #       c) the polls of 17 Nov 08:00-08:59, delivered late in batch 3: their EVENT time is older than the
    #          max(polled_at_epoch) already in the table, so the filter skipped them
    #       d) the polls of 17 Nov 12:00-23:59: batch 3 was too big for one run
    "Q4.1a": None,
    # Q4.1b (experiment b) Without unique_key (strategy append), after batch 2 the uniqueness test on
    #       live_polls fails: how many rows does it report (the N of "FAIL N")?                (a number)
    "Q4.1b": None,
    # Q4.1c A full rebuild (dbt build --full-refresh) would also be correct. Why don't we always do that?
    #       a) a full refresh gives different numbers
    #       b) dbt does not allow it in production
    #       c) it deletes the landing files
    #       d) it re-reads and rewrites the whole history at every run: on a real feed (years of polls, every
    #          few hours) that costs time and money, while the incremental run only processes the new rows
    "Q4.1c": None,
    # Q4.2 What happens to the history if nobody runs the snapshot between batch 2 and batch 3?
    #      a) the batch-2 version (station 6296 with 38 docks, the new name of 38060) is lost for good: the
    #         source was overwritten and a snapshot only sees the state at the moment it runs. A model can be
    #         rebuilt from its sources, a snapshot cannot: back it up like a source
    #      b) nothing is lost: the next run rebuilds the missing version from the source
    #      c) the snapshot fails with an error at the next run
    #      d) dbt keeps every overwritten version of a source in target/
    "Q4.2": None,
    # Q4.3a (step 4.3) What did `dbt source freshness` say for batch 1 delivered "30 hours ago"?
    #       a) PASS   b) WARN (older than 6 h)   c) ERROR STALE (older than 24 h)
    #       d) a runtime error: no file found
    "Q4.3a": None,
    # Q4.3b Why does freshness look at the LOAD time, and where would you run it in production?
    #       a) it answers "is the loader still delivering?": the polls are historical, so their event time is
    #          always old, while the load time says when data last ARRIVED. Run it in the scheduler (Airflow,
    #          CI) before each build, as often as the loader runs, and alert on ERROR
    #       b) because the event time is not stored in the landing tables; run it once a month
    #       c) because the poll times are wrong; run it by hand when a dashboard looks odd
    #       d) it does not matter which time is used; run it once when the project is created
    "Q4.3b": None,
    # Q4.4a (step 4.4) What did dbt say when you built dim_stations with cast(capacity as varchar)?
    #       a) the build passed, and a test failed afterwards
    #       b) the contract failed BEFORE the table was created: data type mismatch on capacity
    #          (VARCHAR vs INTEGER)
    #       c) a compilation error: unknown column capacity
    #       d) nothing: a contract only prints a warning
    "Q4.4a": None,
    # Q4.4b A test would also catch a wrong type. What does a contract give you that a test does not?
    #       a) it is faster to write
    #       b) it checks the values of every row (ranges, nulls) and a test does not
    #       c) it runs BEFORE the build and refuses to create the table, so consumers never see the wrong
    #          shape; a test runs AFTER the build, when the bad table is already there (and maybe read)
    #       d) nothing: they are the same thing
    "Q4.4b": None,
}
