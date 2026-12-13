# dbt lab: answers (open only after you tried)

One answer per question of `LAB.md`, with the same ids (`Q1.1` … `Q4.4b`). Click a line to open it.
**Try first**: write your answer in `my_answers.py`, run `python ../check.py`, then compare. You learn much more
from a wrong guess you correct than from reading the answer first. Nothing in this lab is graded.

The numbers come from the reference run (dbt Core 1.12.7, dbt-duckdb 1.11.1, DuckDB 1.5.5) on the lab dataset.

## Part 1: worked example

<details><summary>Q1.1: why views for staging and tables for marts? (answer b)</summary>
<!-- answer: written -->

- **Staging** models only rename, cast and remove duplicates on top of the landing. As **views** they cost no
  storage, are never stale (a view always reads the current landing data) and are read by one consumer only: the
  next layer.
- **Marts** are read many times, by dashboards and people. As **tables** they are computed once per `dbt build` and
  then read fast.
- You set this once per folder in `dbt_project.yml` (`+materialized: view` / `table`), not in every file.
</details>

<details><summary>Q1.2: how many rows does the uniqueness test on the source flag? (2400)</summary>
<!-- answer: written -->

`WARN 2400`. The landing holds 12 `*_retry.json` files: 12 polls delivered a second time × 200 stations = 2,400 rows
with the same `(station_id, feed_last_updated)`. The test has `severity: warn`: it **documents** the problem without
stopping the build, because staging removes the duplicates (`row_number() … = 1`): 114,000 − 2,400 = 111,600 rows in
`stg_station_status`.
</details>

<details><summary>Q1.4: the command that runs only the staging tests (dbt test --select staging)</summary>

```bash
dbt test --select staging
```

Or `dbt test -s staging`, `dbt test --select path:models/staging`).
`dbt test` runs tests only, it builds nothing; `--select staging` picks the models of the folder `models/staging` and
the tests attached to them, plus the tests of the source they read. `dbt build --select staging` would rebuild the
views too.
</details>

<details><summary>Q1.6a: the smallest value of <code>bikes</code> in stg_station_status (-1)</summary>

In the DuckDB UI, or offline from `velib_dbt/`:

```bash
python ../view_db.py --sql "SUMMARIZE stg_station_status"
```

The `bikes` line shows `min(bikes) = -1` (and `max(bikes) = 98`). Staging does **not** filter: it keeps
every row as delivered, cleaned of duplicates only. These impossible values are handled in Part 2 by business rules:
negative counters become `negative_value`, more bikes than the capacity becomes `over_capacity`, and they go to the
quarantine table instead of disappearing.
</details>

<details><summary>Q1.6b: the largest capacity in dim_stations (60)</summary>

```sql
select max(capacity) from dim_stations;
```

`60` (offline: `python ../view_db.py --sql "select max(capacity) from dim_stations"`): three stations have 60 docks (Cordelières - Arago, Jourdan - Stade Charléty, Bois de Vincennes); the smallest
have 15. The histogram of `capacity` in the column explorer shows the whole distribution at a glance, which a
`count(*)` never does: that is why you look at the data, not only at row counts.
</details>

## Part 2: business rules and marts

<details><summary>Q2.3a: rows reported by the relationships test after the sabotage (1116)</summary>
<!-- answer: written -->

`FAIL 1116`. With `where true` the fact keeps every row, including the **1,116 rows of stations that are not in the
reference data** (`unknown_station`): the `relationships` test returns exactly those orphan rows. The other tests
that fail show the other reasons: `assert_no_row_lost` FAIL 1 (staged ≠ valid + rejected),
`accepted_range` on `bikes` FAIL 18 (the 18 negative counters), `assert_bikes_plus_docks_within_capacity` FAIL 14
(the over-capacity rows), `assert_bike_types_add_up` FAIL 32. The downstream models are **skipped**: `dbt build`
stops bad data from flowing further.
</details>

<details><summary>Q2.3b: a test vs a wrong number in a meeting (answer c)</summary>
<!-- answer: written -->

A test costs seconds at every build and fails **before** anybody reads the number. A wrong number found in a
meeting has already been used (decisions, reports), costs trust in the whole data platform, and takes hours to
trace back to the faulty model. Tests are the cheap insurance of a data team; "the dashboard looks odd" is the most
expensive test there is.
</details>

<details><summary>Q2.5a: the hour when the network is most often empty (9)</summary>

```sql
select poll_hour, period, empty_share from mart_network_rhythm order by empty_share desc limit 3;
```

`9`: `empty_share = 0.1019` at 9:00 (period `morning_peak`), the highest of the day. A second peak comes at
20:00–21:00 (0.0829, 0.0842).
</details>

<details><summary>Q2.5b: why then? (answer a)</summary>
<!-- answer: written -->

Commuting. In the morning people take bikes near home: residential stations empty, stations near offices fill up.
In the evening the flow reverses, plus evening outings. The demand is concentrated in time and space, faster than
the rebalancing trucks can refill the stations. At night (3:00–6:00) almost no station is empty.
</details>

## Part 3: open task

<details><summary>Q3B: where the 3 holes of warn_feed_gaps come from (answer b)</summary>
<!-- answer: written -->

The two holes of about 10 minutes (10.0 and 9.9) are the **2 unreadable JSON files** that the pipeline skips (Day 1,
PySpark lab step 1.2): one missing poll makes one 5-minute step become 10. The 85-minute hole is a **real outage**
of the feed. That is why the test **warns** instead of failing: the holes are real, the test documents them.
</details>

<details><summary>Option A and option C: what a good solution looks like</summary>
<!-- answer: written -->

- **A**: `{'became_empty': 784, 'no_longer_empty': 770}`. `lag(bikes) over (partition by station_id order by
  polled_at_epoch)` gives the previous poll **of the same station**; without `partition by`, you compare two
  different stations. Renting stations only (join `stg_station_information`, `is_renting`).
- **C**: four staged rows (one valid, one negative, one over capacity, one **unknown station with a negative
  counter**) and one station of capacity 10. The trap row expects `unknown_station`: the rules are tested **in
  order**, and "who fixes a station missing from the reference data?" comes before "is the counter plausible?".
  A unit test runs on hand-written rows, before any real data exists: it tests the **logic**, data tests test the
  **data**.
</details>

## Part 4: production patterns

<details><summary>Q4.1a: the 2,400 polls the naive model missed (answer c)</summary>
<!-- answer: written -->

Batch 3 brings the polls of **17 Nov 08:00–08:59 late**, after the 12:00–23:59 polls. The naive filter
`polled_at_epoch > max(polled_at_epoch)` compares with the latest **event** time already in the table (11:59 from
batch 2): the late polls are older, so they are skipped, and they will never be picked up later. 12 polls ×
200 stations = 2,400 rows. `live_polls` filters on the **load** time (`loaded_at`) and gets them.
</details>

<details><summary>Q4.1b: duplicated rows after batch 2 without unique_key (200)</summary>
<!-- answer: written -->

`FAIL 200`. Batch 2 re-delivers the retry file of 16 Nov 23:40 (200 stations), already loaded in batch 1. With
`append` and no `unique_key`, those 200 rows are inserted a second time: the uniqueness test on `live_polls` fails
with 200 rows, and `assert_live_polls_complete` fails too (more rows than distinct polls). `merge` on
`unique_key = [station_id, polled_at_epoch]` updates the existing row instead of adding a copy.
</details>

<details><summary>Q4.1c: why not always --full-refresh? (answer d)</summary>
<!-- answer: written -->

A full refresh re-reads and rewrites the whole history at every run. Here it takes a second; on a real feed (years
of polls every 5 minutes, a run every few hours) it costs compute time and money at every run, while the incremental
run only processes what arrived since the last run. `--full-refresh` stays the tool to **repair** a model after a
logic change.
</details>

<details><summary>Q4.2: a snapshot that did not run between batch 2 and batch 3 (answer a)</summary>
<!-- answer: written -->

`station_information` is **overwritten** at each delivery. A snapshot compares the current rows with its last
version **when it runs**. If it does not run between batch 2 and batch 3, the batch-2 state (station 6296 with
38 docks, the new name of 38060) is never seen: it is lost for good. A model can always be rebuilt from its sources;
a snapshot cannot be rebuilt: it **is** the only copy of the history, so it is a source of truth to back up.
</details>

<details><summary>Q4.3a: freshness for a load 30 hours ago (answer c)</summary>
<!-- answer: written -->

`ERROR STALE`: the rule is `warn_after` 6 hours and `error_after` 24 hours on `_loaded_at`; 30 hours is above both.
</details>

<details><summary>Q4.3b: why the load time, and where to run it (answer a)</summary>
<!-- answer: written -->

Freshness answers "**is the loader still delivering?**". The polls are historical (November 2026), so their event
time is always "old" and says nothing about the pipeline; `_loaded_at` says when data last **arrived**. Run
`dbt source freshness` in the scheduler (an Airflow task, a CI job) before each build, as often as the loader runs,
and alert someone on ERROR.
</details>

<details><summary>Q4.4a: what dbt said for the broken contract (answer b)</summary>
<!-- answer: written -->

The build stops **before** creating the table: *"This model has an enforced contract that failed"*, with a data
type mismatch on `capacity` (`VARCHAR` in the SQL, `INTEGER` in the contract). The table in the warehouse keeps its
previous, correct version.
</details>

<details><summary>Q4.4b: contract vs test (answer c)</summary>
<!-- answer: written -->

A **contract** runs **before** the build and refuses to create the wrong shape: the consumers never see it. A
**test** runs **after** the build: when it fails, the bad table is already in the warehouse and may already have
been read. Contracts check the **shape** (names, types, constraints); tests check the **values**. You need both.
</details>
