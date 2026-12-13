# Answers of the Airflow Vélib' lab

Open an answer **after** you tried: write yours in `my_answers.py`, run `python3 check.py`, then compare.
Numbers come from the replay dataset (16-17/11/2026) and from your own runs.

## Episode 0

<details><summary>Q0.1 Which component runs the Python code of your tasks?</summary>
<!-- answer: written -->

**(b) the worker.** The scheduler decides *what* runs *when* and puts the task in the queue (Redis); a Celery
worker (`airflow-worker`) takes it and runs your function. The API server serves the UI and the REST API; the DAG
processor only *parses* your files (top-level code runs there, at every parse: keep it light, no API call at the
top of a DAG file). In production you add workers to run more tasks at once; the scheduler stays small.
</details>

## Episode 1

<details><summary>Q1.1 Where does the value returned by say_hello go?</summary>
<!-- answer: written -->

**(b) in the metadata database, as an XCom** ("cross-communication"). Two tasks may run in two processes, on two
machines, minutes apart: nothing is shared in memory. Airflow stores the return value (serialised) in PostgreSQL
and gives it to the task that takes it as an argument. Hence the rule: XComs are **small** (a string, a count, a
path), the data lives in the lake. You can see it in the UI: task → **XCom** tab.
</details>

<details><summary>Q1.2 What makes shout run after say_hello?</summary>
<!-- answer: written -->

**(b) passing the result of one as the argument of the other.** `shout(say_hello())` does not run anything when the
file is parsed: it builds the graph (`say_hello >> shout`) and the reference to the XCom. The data flow *is* the
dependency. The order in the file or the names play no role.
</details>

<details><summary>Q1.3 What is the XCom of write_to_lake?</summary>
<!-- answer: written -->

**14.** `wc -c` counts **bytes**: `HELLO VÉLIB'` has 12 characters, but `É` takes 2 bytes in UTF-8 (13 bytes),
plus the newline added by `echo` = 14. With `@task.bash`, the **last line printed** by the command becomes the XCom.
</details>

## Episode 2

<details><summary>Q2.1 data_interval_end of the run started from the trigger form?</summary>
<!-- answer: written -->

**(b) the Logical Date shown in the form.** The form sends a logical date (default: now) and the run's data interval
is that instant. A run started **without** a logical date (REST API, `airflow dags trigger`, another tool) has no
data interval: `data_interval_end` is `None`; so does a form run whose Logical Date field you cleared. `dag_run.run_after` is always set. Code that must work in every case:
`when = data_interval_end or dag_run.run_after`.
</details>

<details><summary>Q2.2 Why the run's date and not datetime.now()?</summary>
<!-- answer: written -->

**(b) a retry, or a re-run of a past day, writes into the same folder again.** The run's date is fixed when the run
is created; `datetime.now()` changes at every try. A task retried after midnight would write into the next day's
folder, and re-running last Monday would write into today's. Same input date → same output place: that is what makes
a task safe to re-run.
</details>

## Episode 3

<details><summary>Q3.1 How many stations in your station_status file?</summary>
<!-- answer: written -->

**About 1,500** (1,525 on 2026-12-06; the number moves slowly as stations open or close). `check.py` compares your
answer with the `stations` value of your own run (XCom of `fetch` or `summary`).
</details>

<details><summary>Q3.2 What does retries=3 do on an HTTP 503?</summary>
<!-- answer: written -->

**(b)** `raise_for_status()` raises on 4xx/5xx, the try fails, the task goes to **up_for_retry** (yellow), waits
`retry_delay` (20 s), runs again; after 1 + 3 failed tries it is **failed** (red) and so is the run. A 503 is
usually temporary: retries absorb it without waking anyone. `timeout=30` matters too: without it a call that never
answers blocks the worker slot forever.
</details>

<details><summary>Q3.3 Which argument creates one task instance per value?</summary>
<!-- answer: written -->

**(b) `feed`**, given to `.expand()`. `.partial(base_url=...)` gives the same value to every instance. The list
given to `.expand()` may come from another task (Episode 4): its length is known only at run time.
</details>

## Episode 4

<details><summary>Q4.1 How many mapped to_parquet instances for 20261116?</summary>
<!-- answer: written -->

**293**: one per raw file of the day (288 polls, one every 5 minutes, plus 5 retried polls stored twice). The
number is decided at run time, from the list returned by `list_raw_files`.
</details>

<details><summary>Q4.2 Which file was rejected?</summary>
<!-- answer: written -->

**`station_status_083500.json`**: a truncated JSON (as a broken API answer would be). `to_parquet` catches the
`ValueError` and reports it, so one bad file does not stop the day: 292 files and 58,400 rows (200 stations per poll
in the replay). The raw file stays untouched in `raw/`: you can look at it, and fix the parser if needed.
</details>

<details><summary>Q4.3 Why return a small dict and not the DataFrame?</summary>
<!-- answer: written -->

**(a)** An XCom is stored in the metadata database (and shown in the UI). A DataFrame of 58,400 rows in it would
slow the database down for every DAG of the platform. Pass **pointers and counts** between tasks; the data travels
through the lake (or an object store).
</details>

## Episode 5

<details><summary>Q5.1 What starts velib_usage?</summary>
<!-- answer: written -->

**(b) the asset event emitted by `publish`** of `velib_formatted` (`outlets=[STATUS_FORMATTED]`). The consumer runs
when its data is ready, not at a guessed time: no "run usage at 02:00 and hope formatting is done", no sensor
polling. In the UI the run type is *asset triggered*, and the Assets view shows producer → asset → consumer.
</details>

<details><summary>Q5.2 empty_pct of the top station on 20261116?</summary>
<!-- answer: written -->

**29.6**: station `653140345` had no bike in 85 of its 287 polls (open stations only, duplicated polls counted
once).
</details>

<details><summary>Q5.3 Hour (Paris time) with the most empty stations on 20261116?</summary>
<!-- answer: written -->

**9** (09:00-09:59 Paris time, 13.5% of the open stations empty). The morning rush empties the stations of the
residential areas. The instants are stored in UTC; `occupancy_by_hour` converts them to `Europe/Paris`, otherwise
the peak would show at 8 (Paris is UTC+1 in November).
</details>

## Episode 6

<details><summary>Q6.1 Which write is safe to retry?</summary>
<!-- answer: written -->

**(b) overwrite the day's files.** Each output has a fixed name derived from its input
(`station_status_083000.json` → `station_status_083000.snappy.parquet`, `part-0.snappy.parquet` for a usage table):
a second run replaces the same files, so the counts do not change (292 files, 58,400 rows). With **append**, every
retry or *Clear* would add a second copy of the day and double the numbers silently. Rule: a task must be
**idempotent** (same input, same output, however many times it runs).
</details>

<details><summary>Q6.2 Top station on 20261117?</summary>
<!-- answer: written -->

**20636368032**: empty in 107 of its 271 polls (39.5%). The second day was formatted and analysed with no code
change: the day travelled as a param (`velib_formatted`) and then inside the asset event (`velib_usage`).
</details>
