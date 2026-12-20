"""YOUR ANSWERS to the questions of the lab (LAB.md, ids Q0.1 ... Q5.3).

How: replace each `None` below with your answer, save, run  python check_results.py  (Docker: lab python check_results.py).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 1234
  - A NAME, in quotes, spelt as Spark prints it -> "station_id"
  - A TIME, in quotes, 24-hour "HH:MM"        -> "17:30"
check_results.py says right / wrong for each id (it does not give the answer away), with a hint and a %.
The explained answers are in ANSWERS.md: open one only after you tried.
★ = optional (stretch), counted apart.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part 0 (part0_first_look.py)
    # Q0.1 How many stations does this one poll contain?
    #      → a whole number, digits only, no quotes, e.g. 1234
    "Q0.1": None,
    # Q0.2 What type is `data.stations` in printSchema()?
    #      a) a struct with one field per station   b) a string holding JSON
    #      c) an array of structs, one element per station   d) a map from station id to counters
    #      → ONE letter in quotes, e.g. "a"
    "Q0.2": None,
    # Q0.3 Why does `num_bikes_available_types` look like [{NULL, 17}, {8, NULL}]?
    #      a) the file is corrupt   b) there are two kinds of stations   c) Spark lost some values
    #      d) each element of the array holds only ONE key (ebike or mechanical); the other key shows as NULL
    #      → ONE letter in quotes, e.g. "c"
    "Q0.3": None,
    # Q0.4 The counters exist twice (num_bikes_available / numBikesAvailable). Which do you keep in a clean table?
    #      a) the camelCase ones   b) the snake_case ones (GBFS standard)   c) both, to be safe   d) neither
    #      → ONE letter in quotes, e.g. "c"
    "Q0.4": None,
    # Q0.5 How many jobs does the Jobs tab of the Spark UI show for the whole script?
    #      → a whole number, digits only, no quotes, e.g. 1234
    "Q0.5": None,

    # ---------------------------------------------------------------- Part 1 (part1_raw_to_fmt.py)
    # Q1.1 (step 1.1) Name of the extra column at the top of the inferred schema?
    #      → the column name in quotes, exactly as printSchema() writes it (underscores included), e.g. "station_id"
    "Q1.1": None,
    # Q1.2 (step 1.1) How many counters appear twice in the inferred schema, under two spellings? (a number)
    #      → a whole number, digits only, no quotes, e.g. 1234
    "Q1.2": None,
    # Q1.3 (step 1.1) Why is schema inference a bad idea in production?
    #      a) JSON cannot be inferred   b) it is only a bit slower
    #      c) it reads every file before the job starts, and the guessed types change when the data changes
    #      d) it silently drops the corrupt files
    #      → ONE letter in quotes, e.g. "a"
    "Q1.3": None,
    # Q1.4 (step 1.2, experiment) What happens with .option("mode", "FAILFAST")?
    #      a) the 2 bad files are skipped silently   b) they land in _corrupt_record, as before
    #      c) Spark repairs the truncated JSON        d) the job stops with an error at the first malformed record
    #      → ONE letter in quotes, e.g. "c"
    "Q1.4": None,
    # Q1.5 (step 1.2) Why is PERMISSIVE the default, and the right mode for a data lake?
    #      a) one bad file must not stop the whole load: bad records are kept aside in _corrupt_record, counted, fixed
    #      b) it is faster   c) FAILFAST does not exist for JSON   d) PERMISSIVE repairs the bad records
    #      → ONE letter in quotes, e.g. "c"
    "Q1.5": None,
    # Q1.6 (step 1.6b) Which toy row (1, 2 or 3) changes reason when the first two rules are swapped? (a number)
    #      → the number of the toy row: 1, 2 or 3, no quotes, e.g. 3
    "Q1.6": None,
    # Q1.7 (step 1.6b) Which rule must come first? "unknown_station", "negative_value" or "over_capacity"
    #      → one of the three rule names in quotes, spelt as above, e.g. "over_capacity"
    "Q1.7": None,
    # Q1.8 (think about it) Why do we KEEP the rejected rows instead of dropping them?
    #      a) Parquet needs every row
    #      b) so that the owner of each problem can count it, fix the cause and replay the rows; a silent drop hides it
    #      c) to make the fmt table bigger   d) Spark cannot drop rows
    #      → ONE letter in quotes, e.g. "c"
    "Q1.8": None,
    # Q1.9 (think about it) Why is `raw` never modified?
    #      a) JSON files are read-only   b) Spark cannot write JSON
    #      c) it is the only copy of what we received: when a step has a bug, we fix the code and rebuild fmt from raw
    #      d) to save disk space
    #      → ONE letter in quotes, e.g. "a"
    "Q1.9": None,
    # Q1.10 (step 1.7) How many `date=...` folders are in data/fmt/stationfeed/station_status?
    #       → a whole number, digits only, no quotes, e.g. 1234
    "Q1.10": None,
    # Q1.11 (step 1.7) Which is smaller on disk?   a) data/raw (JSON)   b) data/fmt (Parquet)
    #       → ONE letter in quotes, e.g. "c"
    "Q1.11": None,

    # ---------------------------------------------------------------- Part 2 (part2_fmt_to_agg.py)
    # Q2.1 (step 2.4) Which hour of the day (0-23) has the highest empty_share?
    #      → the hour as a whole number from 0 to 23, no quotes, e.g. 14 for 14:00-14:59
    "Q2.1": None,
    # Q2.2 (step 2.4) Why is there a dip of empty stations around 5-6 a.m.?
    #      a) the feed is down at night   b) stations close at night
    #      c) a rebalancing truck refills the stations at 04:30, and almost nobody rides at night
    #      d) Spark ignores the night hours
    #      → ONE letter in quotes, e.g. "a"
    "Q2.2": None,
    # Q2.3 (step 2.1) Why broadcast the station table in the join?
    #      a) to sort it   b) a broadcast join removes duplicates   c) a left join needs it
    #      d) it is tiny: every executor gets a full copy, so the big status table does not move (no shuffle)
    #      → ONE letter in quotes, e.g. "c"
    "Q2.3": None,
    # Q2.4 (step 2.5) The DataFrame version and the SQL version of 2.3:
    #      a) go through the same optimiser: same plan, same result   b) SQL is slower
    #      c) SQL avoids the shuffle   d) they can give different top 10s
    #      → ONE letter in quotes, e.g. "c"
    "Q2.4": None,

    # ---------------------------------------------------------------- Part 3 (part3_empty_events.py)
    # Q3.1 (step 3.5) What does the warning "No Partition Defined for Window operation!" mean?
    #      a) all rows go to ONE partition, one task does all the work: fine for 560 rows, a disaster for 560 million
    #      b) the query is wrong   c) the rows are sorted at random   d) the window ignores orderBy
    #      → ONE letter in quotes, e.g. "c"
    "Q3.1": None,
    # Q3.2 (step 3.5) What are the two holes of about 10 minutes?
    #      a) the feed outage   b) one missed poll each: the 2 unreadable files of step 1.2
    #      c) the duplicate polls   d) a time change
    #      → ONE letter in quotes, e.g. "c"
    "Q3.2": None,
    # Q3.3 (step 3.3) A station became empty DURING the 85-minute outage. What does your events table show?
    #      a) nothing, the event is lost   b) the event at the exact time the station became empty
    #      c) the event at the first poll after the hole, so its time is late   d) Spark interpolates the missing polls
    #      → ONE letter in quotes, e.g. "a"
    "Q3.3": None,
    # Q3.4 ★ (step 3.6) What happens at the time of day you found?
    #      a) the morning rush hour   b) the rebalancing truck   c) the feed outage   d) a duplicate poll
    #      → ONE letter in quotes, e.g. "c"
    "Q3.4": None,

    # ---------------------------------------------------------------- Part 4 (part4_understand.py)
    # Q4.1 Which step creates the `Exchange hashpartitioning` node (the shuffle)?
    #      a) filter("is_renting")   b) join(F.broadcast(info), ...)   c) groupBy(...).agg(...)   d) orderBy(...).limit(10)
    #      → ONE letter in quotes, e.g. "a"
    "Q4.1": None,
    # Q4.2 What does `PushedFilters` mean in the plan?
    #      a) filters Spark gave up on   b) filters evaluated inside the Parquet reader, which skips data that cannot match
    #      c) filters run on the driver   d) filters of another query
    #      → ONE letter in quotes, e.g. "c"
    "Q4.2": None,
    # Q4.3 You add .filter("date = '2026-11-16'") and explain() again. What changes?
    #      a) Spark reads both folders, then filters   b) a new Exchange appears
    #      c) PartitionFilters shows the date: only the folder date=2026-11-16 is read   d) nothing
    #      → ONE letter in quotes, e.g. "a"
    "Q4.3": None,
    # Q4.4 How many tasks run in the stage that reads the Parquet files?
    #      → a whole number, digits only, no quotes, e.g. 1234
    "Q4.4": None,
    # Q4.5 Compared with the line "no cache, after" (not with the 1st run), what does the cache give?
    #      a) always several times faster   b) always slower   c) cache only works on a cluster
    #      d) little or no gain: small data, already fast to read; cache pays when a DataFrame costly to rebuild is reused
    #      → ONE letter in quotes, e.g. "c"
    "Q4.5": None,
    # Q4.6 ★ (Q5 of the script) Why does the cache pay with the three questions on `polls`?
    #      a) the operating system caches the JSON files   b) Spark caches every DataFrame by itself
    #      c) without cache each action re-reads and re-parses all the JSON files, explodes, deduplicates and joins
    #         again; with the cache the three actions read memory   d) the cached data is compressed
    #         → ONE letter in quotes, e.g. "a"
    "Q4.6": None,

    # ---------------------------------------------------------------- Part 5 ★ (part5_stretch.py, your own code)
    # Q5.1 ★ (a) Which format answers count() and avg(one column) faster, and why?
    #      a) JSON: it is plain text   b) Parquet: count() reads row counts from the file footers, avg() reads one column
    #      c) the same time   d) JSON: there is no schema to read
    #      → ONE letter in quotes, e.g. "c"
    "Q5.1": None,
    # Q5.2 ★ (b) Which node of the UDF plan shows that rows travel to Python and back? (a name, from explain())
    #      → the node name in quotes, as explain() prints it, without the "+-" and the "(n)" number, e.g. "HashAggregate"
    "Q5.2": None,
    # Q5.3 ★ (c) At what time (HH:MM) starts the 1-hour window with the most bikes returned?
    #      → the window start in quotes, 24-hour "HH:MM" as printed in the `window` column, e.g. "17:30"
    "Q5.3": None,
}
