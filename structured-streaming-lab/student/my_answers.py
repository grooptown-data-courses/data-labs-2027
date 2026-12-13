"""YOUR ANSWERS to the questions of the lab (LAB.md and the part scripts, ids Q0.1 ... Q4.1).

How: replace each `None` below with your answer, save, run  python check_results.py  (or python check_results.py 2).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 57
  - A TIME, in quotes, 24-hour "HH:MM"       -> "07:45"      (two digits for the hour: "07:45", not "7:45")
check_results.py says right / wrong for each id (it does not print the answer), with a hint and a %.
The explained answers are in ANSWERS.md: open one only after you tried.   ★ = optional, counted apart.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part 0 (part0_first_look.py)
    # Q0.1 `key` and `value` arrive as BINARY. What must you do with `value` before using its fields?
    #      a) cast it to string, then parse the JSON text with a schema (from_json)   b) decode it from base64
    #      c) nothing: Spark reads JSON fields straight from binary                     d) cast it to an integer
    #      → ONE letter in quotes, e.g. "c"
    "Q0.1": None,
    # Q0.2 Which column says when the bikes were counted (the one for "empty stations per hour")?
    #      a) the Kafka `timestamp`   b) `polled_at` inside the message   c) `offset`   d) either: they are always equal
    #      → ONE letter in quotes, e.g. "c"
    "Q0.2": None,
    # Q0.3 In the live output, one `polled_at` counts 400 messages instead of 200. Which one?
    #      → a time in quotes, 24-hour "HH:MM", as `polled_at` is printed in terminal 1, e.g. "07:45"
    "Q0.3": None,
    # Q0.4 Where do the extra 200 messages come from?
    #      a) Spark counted the batch twice   b) Kafka copies every message to two partitions
    #      c) the feed sent the same poll twice (a retry): with at-least-once delivery, duplicates happen
    #      d) a bug in the console sink
    #      → ONE letter in quotes, e.g. "a"
    "Q0.4": None,
    # Q0.5 Which step of Part 1 removes them?
    #      a) 1.2 parse   b) 1.3 watermark + dropDuplicates   c) 1.4 join with the station list   d) 1.5 checkpoint
    #      → ONE letter in quotes, e.g. "c"
    "Q0.5": None,
    # Q0.6 What does the stream show of the messages sent BEFORE it printed "Streaming: ..."?
    #      a) all of them, from offset 0   b) only the last one   c) Spark stops with an error
    #      d) none: startingOffsets=latest starts at the END of the topic
    #      → ONE letter in quotes, e.g. "c"
    "Q0.6": None,

    # ---------------------------------------------------------------- Part 1 (part1_kafka_to_fmt.py)
    # Q1.1 How many micro-batches WITH DATA did the fmt query run (the [fmt] batch lines)?
    #      → a whole number, digits only, no quotes, e.g. 1234
    "Q1.1": None,
    # Q1.2 Why does the Part 1 job stop, although a stream is "never finished"?
    #      a) Kafka closes the topic at the end   b) an error stops it   c) the checkpoint is full
    #      d) trigger(availableNow=True): process what is in the topic when the query starts, in micro-batches, then stop
    #      → ONE letter in quotes, e.g. "c"
    "Q1.2": None,
    # Q1.3 Without the watermark, what happens to the memory of a dedup query that runs for a year?
    #      a) nothing changes   b) Spark refuses to start   c) the state keeps every (station, polled_at) key ever seen:
    #      it grows until the job runs out of memory   d) Spark forgets keys older than one hour by itself
    #      → ONE letter in quotes, e.g. "a"
    "Q1.3": None,
    # Q1.4 Why does each query get its OWN checkpoint folder?
    #      a) a checkpoint is the memory of ONE query (its offsets, commits and state): two queries would overwrite
    #      each other's progress   b) to save disk space   c) it makes Spark faster   d) Spark needs at least two
    #      → ONE letter in quotes, e.g. "c"
    "Q1.4": None,

    # ---------------------------------------------------------------- Part 2 (part2_windows.py)
    # Q2.1 Day 1 gave 9 384 station-hours, the stream 9 190. Which hour of 2026-11-17 is missing?
    #      → the start of the missing hour in quotes, 24-hour "HH:MM", e.g. "07:00"
    "Q2.1": None,
    # Q2.2 Why does that hour never come out, although all the data has been read?
    #      a) a bug of the Parquet sink   b) the last hour is always dropped by Spark
    #      c) append writes a window only when the watermark (latest polled_at - 10 min) passes its end; no later poll
    #      arrives, so the watermark never passes it: a newer poll would close it   d) maxFilesPerTrigger skipped it
    #      → ONE letter in quotes, e.g. "a"
    "Q2.2": None,
    # Q2.3 Without the withWatermark(...) line, what does Spark do with this append query?
    #      a) writes every window at every micro-batch   b) refuses to start it: append + a streaming aggregation
    #      needs a watermark   c) writes nothing, without an error   d) writes only the last window
    #      → ONE letter in quotes, e.g. "a"
    "Q2.3": None,
    # Q2.4 Which hour of the day (0-23) has the highest empty_share?
    #      → the hour as a whole number from 0 to 23, no quotes, e.g. 14 for 14:00-14:59
    "Q2.4": None,
    # Q2.5 Why is `complete` fine for the daily rhythm, but not for one row per station and per hour on a stream
    #      that never stops?
    #      a) complete rewrites the WHOLE result table at every micro-batch: 24 rows stay small, one row per station-hour
    #      grows for ever (state and output)   b) complete cannot write to the memory sink   c) complete needs a
    #      watermark   d) complete loses rows
    #      → ONE letter in quotes, e.g. "c"
    "Q2.5": None,

    # ---------------------------------------------------------------- Part 3 (part3_empty_events_state.py)
    # Q3.1 Why can Spark not compute "the previous row" (lag) on a stream?
    #      a) lag() is not installed   b) a stream has no end and no global order: "the previous row" would need every
    #      past row; Spark refuses, and we keep a small state per station instead   c) lag works only in SQL
    #      d) Kafka forbids it
    #      → ONE letter in quotes, e.g. "c"
    "Q3.1": None,
    # Q3.2 Why must the first poll of a station never create an event?
    #      a) there is no previous state to compare with: an event would be invented   b) Spark skips first rows anyway
    #      c) the first poll is always empty   d) to go faster
    #      → ONE letter in quotes, e.g. "c"
    "Q3.2": None,
    # Q3.3 What happens to the state (one boolean per station) when the script is restarted?
    #      a) it is lost: every station starts from scratch   b) Kafka keeps it   c) it is saved in the checkpoint
    #      (state/) at every micro-batch and loaded again: the restart goes on with the same values   d) pandas keeps it
    #      → ONE letter in quotes, e.g. "a"
    "Q3.3": None,
    # Q3.4 Millions of keys that stop sending (stations removed for ever): what keeps the state from growing for ever?
    #      a) nothing is needed: state is free   b) restart the job every day   c) more memory
    #      d) a timeout (GroupStateTimeout) that removes the state of keys that stay silent too long
    #      → ONE letter in quotes, e.g. "c"
    "Q3.4": None,
    # Q3.5 ★ A retry duplicate arrives AFTER the next poll, outside the watermark. Can detect() create a wrong event?
    #      a) no, never   b) yes: it compares the old row with the newest state and can emit a false event; fix: keep the
    #      last polled_at in the state and ignore older rows   c) Kafka rejects late messages   d) Spark sorts every row
    #      → ONE letter in quotes, e.g. "c"
    "Q3.5": None,

    # ---------------------------------------------------------------- Part 4 (crash and restart)
    # Q4.1 After the crash and the restart, why is the result exact, with no loss and no duplicate?
    #      a) luck   b) Kafka deletes the messages once read   c) checkpoint (which offsets each batch reads, which
    #      batches are committed) + replayable source (Kafka keeps the messages: the batch reads the same offsets again)
    #      + idempotent sink (the file sink logs its batches in _spark_metadata and skips a batch it already wrote)
    #      d) Spark keeps everything in memory
    #      → ONE letter in quotes, e.g. "a"
    "Q4.1": None,
}
