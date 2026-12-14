# Kafka lab — 5 stretch tasks (for those who are done)

Give this page (only this page) to students who have finished the lab's core path (exercises 0–3) early. ★ = 15–20 min, ★★ = 30–40 min, ★★★ = about 60 min (exact times in the table).
All tasks use the **replay** in `velib-stations` (114 000 messages: your exercise 1, or the catch-up below, in the lab):

```bash
python catchup.py 2
```
X1 and X2 go deeper than lab exercises 8 (lag) and 7 (partitions): pairs who did those two can start at X3.
Same tools as the lab: Python + `confluent-kafka`, the lab broker. No new install.

**Rules.** Name your topics and groups `stretch-...` so that they never disturb the lab topics. Read the broker address
from `os.environ.get("BOOTSTRAP", "localhost:9092")`. Each task ends with a **self-check**.

| Task | Time | Self-check |
|---|---|---|
| X1 ★ Consumer-lag monitor | 15 min | demo group: committed 1 000, lag 113 000 |
| X2 ★ Keys, partitions, consumer groups | 20 min | keyed topic: 0 stations in more than one partition |
| X3 ★★ Hourly windows on event time, by hand | 40 min | 9 190 station-hours, 106 756 polls, 0 late |
| X4 ★★ Exercise 2 survives a restart | 30 min | compacted run: 24 485 events, like a run with no restart |
| X5 ★★★ Exactly-once with transactions, and a real crash | 60 min | eos + read_committed: each event exactly once |

---

## X1 ★ — A consumer-lag monitor
*Lag* = last offset written in a partition − offset the group has committed = what the group still has to read.
1. Make a group `stretch-lag-demo` that reads **exactly 1 000** messages of `velib-stations`, commits, and closes.
2. Write a script that prints, for **every** consumer group of the broker: group, topic, partition, committed, end, lag.
   Use `AdminClient.list_consumer_groups()`, `list_consumer_group_offsets()` and a consumer's `get_watermark_offsets()`.
3. Add `--watch 2` (refresh every 2 s) and watch the lag of exercise 2 go down while it runs.

**Self-check:** `stretch-lag-demo  velib-stations  0  1000  114000  113000`.
*Question: in exercise 2 the lag reaches 0 and stays there. Is the job finished? (A stream never finishes.)*

## X2 ★ — Keys, partitions and consumer groups
1. Create `stretch-stations-keyed` and `stretch-stations-nokey`, **3 partitions** each. Copy `velib-stations` into both: with the key (the station id) into the first, with **no key** into the second.
2. For each topic: messages per partition, and how many stations appear in more than one partition.
3. Start **two consumers in the same group** on the keyed topic (two `Consumer` objects in one script is fine). Use `on_assign` to print which partitions each one gets, and count what each one reads.

**Self-check:** keyed: `{0: 38760, 1: 37620, 2: 37620}` and 0 stations split · no key: the split changes from run to run and stations are spread over several partitions · group: one member gets 2 partitions (76 380 messages), the other 1 (37 620).
*Question: exercise 2 compares a poll with the previous poll of the same station. Which of the two topics can it use with 3 instances, and why?*

## X3 ★★ — Hourly windows on EVENT time, written by hand
This is what Spark Structured Streaming will do for you in the next lab. Doing it once by hand takes the magic out of it.
Read `velib-stations` and keep, per window `(station, hour of polled_at)`: number of polls, sum of bikes, empty polls.
- Clean like the streaming lab: drop duplicates `(station_id, polled_at)`, drop unknown stations, negative values, more bikes than capacity (capacities: `data/raw` station information file), keep only stations that rent.
- **Watermark** = latest `polled_at` seen − 10 min. A window is *final* once its end ≤ watermark: write it to topic `stretch-station-hourly` and forget it.
- A message for a window already final is *late*: drop it and count it.
- Then add `--disorder 100` (hold back every 100th message and send it into your loop 2 000 messages later, ≈ 50 min of data) and `--delay 120`.

**Self-check (default):** 114 000 messages · 2 400 duplicates · 1 148 rejected · 1 369 not renting · 0 late · **9 190 station-hours · 106 756 polls** · 194 windows still open · last final hour 2026-11-17 22:00.
`--disorder 100`: 402 late, 9 188 emitted · `--delay 120 --disorder 100`: 3 late, but 582 windows still open and the last final hour is 20:00.
*Question: what did the longer delay cost you? Name two things.*

## X4 ★★ — Exercise 2 survives a restart
Exercise 2 keeps `last[station]` in a Python dict: after a restart the dict is empty, and the first message of each station cannot be compared.
1. **Naive:** run exercise 2's logic on the first 57 000 messages (commit, stop), then on the rest in a second "life" with an empty dict. Count the events.
2. **Compacted:** every time `last[station]` changes, also write it to `stretch-x4-state-compacted` (key = station, `cleanup.policy=compact`). At the start of a life, read that topic from the beginning to rebuild the dict.
3. Compare both totals with exercise 2 run in one go.

**Self-check:** naive 12 167 + 12 308 = **24 475** (10 events lost) · compacted 12 167 + 12 318 = **24 485** = exercise 2 in one go.
*Question: your state topic holds 24 685 messages for 200 stations. Why not 200? When will it shrink?*

## X5 ★★★ — Exactly-once, with a real crash
X4 commits offsets **after** writing its outputs: correct only if the job never dies between the two. Now make it die.
1. `--mode alo` (at-least-once): X4's job, commit every 500 messages, and `os._exit(1)` right after message 60 250 (after `flush()`, before the commit). Restart it: how many events now? Which ones are duplicated?
2. `--mode eos` (exactly-once semantics): one Kafka **transaction** per 500 messages, holding the events, the state **and** the consumer offsets (`init_transactions`, `begin_transaction`, `send_offsets_to_transaction`, `commit_transaction`). Same crash, same restart, **same `transactional.id`**.
3. Count the output topic twice: with `isolation.level=read_committed` and with `read_uncommitted`.

**Self-check:** alo: 24 489 events (2 duplicates and 2 that should not exist) · eos: read_committed **24 485** (each event exactly once), read_uncommitted 24 496 (the aborted batch is still in the log).
*Question: Spark's Kafka sink (streaming lab) is at-least-once. Where exactly does this exactly-once guarantee stop?*
Tip: use `session.timeout.ms=6000` on your consumers, otherwise each restart waits 45 s for the dead member to leave the group.
