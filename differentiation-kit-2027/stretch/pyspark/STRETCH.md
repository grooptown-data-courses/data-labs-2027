# PySpark lab — 5 stretch tasks (for those who are done)

Give this page (only this page) to students who have finished a part early. The tasks go from ★ (15 min) to ★★★ (30–45 min).
They are **not** the same as `part5_stretch.py` of the lab (Parquet vs JSON, UDF (user-defined function) vs built-in, windows preview): do those first if you have not.

**Rules.** Write your own file `x<N>_<name>.py` in your lab folder, next to `common.py`, and start it with
`from common import get_spark, FMT_STATUS, ...` like the lab parts. No new package is needed. Each task ends with a
**self-check**: if your numbers match, you are right; if not, re-read the statement before asking for a hint.

| Task | Needs | Time | Self-check |
|---|---|---|---|
| X1 ★ Slots out of service | Part 1 (`fmt/` exists) | 15 min | 2.28% of slots out of service |
| X2 ★ Morning data-quality report | Part 1 | 15 min | 1.03% of rows rejected each day |
| X3 ★★ Pivot: day × time band | Part 1 | 20 min | worst band: 20:00–24:00, 7.68% empty |
| X4 ★★★ Empty periods without the events table | Part 1 | 30 min | 768 closed periods, avg 34.6 min |
| X5 ★★★ Nearest rescue station | Parts 1 and 3 | 45 min | median walk 559 m |

Behind on time? Jump to the state you need: `python <kit>/rescue/jump.py pyspark P2` (see the kit README).

---

## X1 ★ — Slots out of service (and questioning your data)
A station has `capacity` slots. At a poll, `bikes` can be taken and `docks` can be used. Everything else is **out of service**
(a broken bike blocked in its dock, a dock out of order): `missing = capacity - bikes - docks`.
1. Join the clean polls (fmt status) with the station reference to get `capacity`. How many polls have `missing < 0`? (That would be a data bug.)
2. Over all polls: what % of the slots are out of service? What % of the polls have at least one missing slot?
3. Per station, compute `min(missing)` and `max(missing)` and count the stations per `(min, max)` pair. **What do you notice? What does it tell you about this dataset?**
4. Which station is the exception?

**Self-check:** 0 negative · 2.28% of slots · 47.0% of polls · 197 stations, and all but one have min = max… find what that means.
*Question to answer in one sentence: would you publish a "most broken stations" ranking from this data?*

## X2 ★ — The data-quality report a data owner reads every morning
Part 1 wrote the clean rows **and** the rejected rows with a `reason`. Build a report:
1. Rejected rows per reason.
2. Per day (`polled_at` date): total rows (clean + rejected), rejected rows, % rejected (2 decimals).
3. The 2 stations with the most rejected rows, with their reason.

**Self-check:** unknown_station 1 116 · negative_value 18 · over_capacity 14 · each day 1.03% rejected (57 400 and 54 200 rows) · top 2 stations have 558 rejected rows each.
*Question: the two top stations do not exist in the reference. Is it the feed's fault or the reference's? Who do you call?*

## X3 ★★ — When are stations empty? A pivot table
Only renting stations. Make 5 time bands (prefix them `1_` … `5_` so that the columns sort in time order) from the hour of `polled_at`: `night_0-6`, `morning_6-10`, `day_10-16`, `evening_16-20`, `late_20-24`.
Output: one row per **day** (`date_format(polled_at, "yyyy-MM-dd EEE")`), one column per band, value = % of polls with 0 bikes (1 decimal). Use `groupBy(...).pivot(...)`.
Give the list of bands to `pivot()` (why is that faster and safer?). Then find the worst band over the whole period.

**Self-check:** Monday row `1.2 | 7.4 | 8.0 | 3.7 | 7.7` · worst band `late_20-24` with 7.68%.

## X4 ★★★ — Empty periods straight from the polls ("gaps and islands")
Part 3 built events first, then periods. Do it **from the polls only**, without `lag`:
a run of identical states (`empty` / `not empty`) of a station is an *island*. Number the polls of a station
(`row_number` over station ordered by time) and number them again over (station, state). Look at the difference of the two numbers inside a run.
1. Give each island an id, then keep the empty islands with their first and last poll.
2. An empty island is *closed* if the station has a poll after it. Its length = first non-empty poll after it − its first poll.
3. Classify the empty islands: already empty at the first poll / closed / still empty at the last poll.

**Self-check:** already empty at first poll 2 · closed 768 · still empty at last poll 16 · closed: avg 34.6 min, longest 545 min (same as Part 3.4: two methods, one answer).

## X5 ★★★ — A station just became empty: where is the nearest station with ≥ 5 bikes?
For each `became_empty` event of Part 3, find the nearest **other** station that had **at least 5 bikes at that same poll**.
- Distance: haversine with built-in functions only (`F.radians`, `F.sin`, `F.cos`, `F.asin`, `F.sqrt`), Earth radius 6 371 km. No UDF.
- It is an equi-join on `polled_at` that fans out (many-to-many): join each event with every station polled at the same `polled_at`, compute the distance, keep the smallest (`row_number` or `F.min_by`). The join key is an equality; the "nearest" part is a distance + minimum computed after the join.
- Report: number of events with a rescue station, median walk (`percentile_approx`), % within 300 m and within 500 m, and, among stations that became empty at least 5 times, the one whose rescues are the farthest on average.

**Self-check:** 784 events, all with a rescue station · median 559 m · 15.1% within 300 m · 42.7% within 500 m · farthest on average: Place Henri Dunant (≈ 3.7 km).
*Question: look at `explain()`. How many rows did the join build before you kept the nearest one? Would it scale to 1 500 stations?*
