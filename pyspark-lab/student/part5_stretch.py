"""Part 5 (stretch, for those who are done) - three open questions. Write your own code; there is no template.
Answers Q5.1-Q5.3 go in my_answers.py (python check_results.py 5). For (c), read the LAB.md box "a Python UDF and a time window" (Part 5).

(a) Parquet vs JSON. Count the rows of data/raw (JSON, flattened) and of data/fmt (Parquet) and time both. Then compute
    the average of one column only. Which format wins, and why (columnar, schema, compression)?  -> Q5.1

(b) Python UDF vs built-in function. Write a UDF that returns 'empty' / 'low' / 'ok' / 'full' from bikes and capacity, then do
    the same with F.when. Compare the `explain()` output and the time on all rows. Which plan node sends the rows to Python?  -> Q5.2

(c) Preview of tomorrow (Structured Streaming). Compute the number of bikes returned (positive differences between two polls)
    per station per 1-hour window with F.window("polled_at", "1 hour"). Tomorrow you will write the very same groupBy on a stream.
    Sort by bikes returned (desc): at what time does the top window start?  -> Q5.3
"""
