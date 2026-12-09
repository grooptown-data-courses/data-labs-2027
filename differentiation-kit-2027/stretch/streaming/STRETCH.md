# Structured Streaming lab — 5 stretch tasks (for those who are done)

Give this page (only this page) to students who have finished a part early. ★ = 15 min, ★★ = 30 min, ★★★ = 45+ min.
Work in your streaming lab folder, next to `common.py` and `clean_stream.py`, and import from them like the lab parts.
No new install: the Kafka connector is already in `get_spark()`.

**Rules.** Write every output under `data/stream/stretch/` and use **your own checkpoint names** (`checkpoint("stretch_x1")`…):
never reuse a lab checkpoint. Name your topics `stretch-...`. Use `.trigger(availableNow=True)` so each run ends by itself.
Creating a topic needs no new tool: `spark._jvm.org.apache.kafka.clients.admin.Admin` is the Kafka admin client already in Spark (hint ladder available from the teacher).

| Task | Needs | Time | Self-check |
|---|---|---|---|
| X1 ★ A Kafka sink, and what the checkpoint protects | Part 3 | 15 min | 1 554 → 1 554 → 3 108 messages |
| X2 ★ Sliding windows over the network | Part 1 | 15 min | 189 windows, worst 09:15–10:15 at 13.29% |
| X3 ★★ The watermark trade-off, measured | Part 0 (topic filled) | 30 min | 50 rows dropped with 10 min, 0 with 2 h |
| X4 ★★ foreachBatch: a "current status" table | Part 1 | 30 min | 198 stations, 14 empty, 4 not renting |
| X5 ★★★ Alert when a station is STILL empty after 60 min | Part 1 | 45+ min | 768 periods, avg 34.7 min, 116 alerts |

---

## X1 ★ — Send the events back to Kafka, then break the checkpoint
1. Read Part 3's events (`AGG_EVENTS`) as a stream and write them to a new topic `stretch-empty-events`: key = station id (string), value = `to_json(struct(station_id, polled_at, event))`.
2. Count the topic. Run the same query again with the **same** checkpoint, count again. Then with a **new** checkpoint, count again.

**Self-check:** 1 554 → 1 554 → 3 108.
*Question: the Kafka sink is at-least-once. Who must deduplicate, and on which natural id?*

## X2 ★ — Sliding windows over the whole network
Part 2 used tumbling windows (each poll in one hour). Use `F.window("polled_at", "1 hour", "15 minutes")` over **all** renting stations
(no `station_id` in the `groupBy`), with a 10-minute watermark, `memory` sink. Per window: polls and % of empty polls.

**Self-check:** 189 windows, first starts 2026-11-15 23:15, last 2026-11-17 22:45 · worst: 2026-11-16 09:15–10:15, 13.29% · sum of polls over all windows 430 515.
*Question: why is 430 515 close to 4 × the number of polls, but not exactly?*

## X3 ★★ — The watermark trade-off, measured
1. Batch job: copy `velib-stations` into `stretch-late` (1 partition) in a new order: the message at offset `o` with `o % 100 == 99` goes to position `o + 2000` (≈ 50 min of data late), the others stay at `o`.
2. Stream the hourly windows of Part 2 (count of polls per station and hour) **straight from Kafka**, with `maxOffsetsPerTrigger` = 1 000, three times: ordered topic with 10 min · late topic with 10 min · late topic with 2 hours.
3. For each run, read Spark's own numbers in `query.recentProgress`: `stateOperators[0].numRowsDroppedByWatermark` (sum over batches) and `numRowsTotal` of the last batch (windows still open).

**Self-check:** 1 140 messages moved · ordered/10 min: 9 400 windows, 0 dropped, 200 open · late/10 min: **50 dropped** · late/2 h: 0 dropped, 9 000 windows written, **600 open**.
*Question: try `maxOffsetsPerTrigger` = 5 000. Nothing is dropped any more. Why? (When does Spark move the watermark?)*

## X4 ★★ — foreachBatch: keep a "current status of every station" table
No file sink can do an UPSERT. With `foreachBatch(fn)`, `fn(batch_df, batch_id)` gets each micro-batch as a normal DataFrame.
Read the fmt status as a stream (`maxFilesPerTrigger` 3). In `fn`: union the batch with the previous snapshot, keep the newest row per station,
write it to `data/stream/stretch/x4_current_status/v_<batch_id>` (5 digits). Keep only the last 2 versions.

**Self-check:** last version `v_00004` · 198 stations · newest poll 2026-11-17 23:55 · 14 empty right now · 4 not renting.
*Question: why name the folder after `batch_id` instead of "current"? What happens if Spark crashes after the write and replays the batch?*

## X5 ★★★ — Alert when a station is STILL empty after 60 minutes
Part 3 remembered only "was it empty?". Use `applyInPandasWithState` with `GroupStateTimeout.EventTimeTimeout` and a state
`(was_empty boolean, since timestamp, alerted boolean)` on `clean_stream(spark)` (it already sets a 10-minute watermark). Output rows `(station_id, at, kind, minutes)`:
- `empty_period` with its length in minutes when a station is no longer empty;
- `still_empty_60min` **once** per period, as soon as you know the station has been empty for 60 min. Two ways to know it: a new poll proves it, **or** the station sends nothing and the watermark passes `since + 60 min` (set a timeout with `state.setTimeoutTimestamp`, then handle `state.hasTimedOut`).

**Self-check:** 768 periods, avg 34.7 min, longest 545 min · 116 alerts · 109 closed periods longer than 60 min, and only 3 of them closed without an alert first (all 3 during the feed hole of 2026-11-17 01:05–02:30).
*Questions: (1) Why does a timeout-only version give almost no alerts on this replay? (Count the hours of data in one micro-batch.)
(2) The batch lab (PySpark 3.4) says avg 34.6 min for the same 768 periods: find the difference.*
