# Kafka lab: answers to the TODOs and the questions

Open an answer **after** you tried.

- **TODO answers**: the full code of every TODO of `ex1_ingest.py` … `ex8_lag.py`. Try Hint 1, then Hint 2 (folded
  under each exercise in `README.md`) before you open one.
- **Questions**: one explained answer per question id of `README.md`, with the value to write in `my_answers.py`
  (`check.py N` already told you right or wrong).

## Exercise 0

### Exercise 0: questions

<details><summary>Q0.1 Leader, Replicas, Isr, replication factor 1</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q0.1": "b"`

Each partition has a **leader** (the broker that serves its reads and writes), a list of **replicas** (the brokers
that hold a copy) and the **ISR**, the in-sync replicas (the copies that are up to date). With one broker, every
partition shows `Leader: 1 Replicas: 1 Isr: 1`. Replication factor 1 = a single copy: if that disk is lost, the data
is lost. Production clusters use 3 copies (and `min.insync.replicas=2` so that a write is acknowledged by two of them).
</details>

<details><summary>Q0.2 Reading twice gives the same messages</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q0.2": "c"`

Reading does not delete. A topic is a **log**: messages stay until the retention limit (7 days by default, or a size
limit), and every reader keeps its own position (offset). Many independent readers can read the same data, and a
reader can **replay** from the start. In a classic queue, a message is gone once one reader has taken it.
</details>

<details><summary>Q0.3 Why refuse to create unknown topics</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q0.3": "a"`

With automatic creation, a typo (`velib-statons`) silently creates a new, empty topic with default settings (1
partition, default retention): the producer writes into the wrong place and nobody notices. Creating topics on
purpose also makes you choose the partition count and the replication factor, which are hard to change later.
</details>

## Exercise 1

### Exercise 1: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 1.1 answer</summary>

```python
producer = lab.Producer({**lab.BASE, "enable.idempotence": True})
```
An idempotent producer: one setting, off by default in this client.
</details>

<details><summary>TODO 1.2 answer</summary>

```python
msg = {"station_id": sid,
       "num_bikes_available": s["num_bikes_available"],
       "num_docks_available": s["num_docks_available"],
       "is_renting": int(s.get("is_renting", 1)),
       "polled_at": polled_at}
```
The 5 fields, with their types (station id as text, is_renting as an int).
</details>

<details><summary>TODO 1.3 answer</summary>

```python
while True:
    try:
        producer.produce(topic, key=sid, value=json.dumps(msg), on_delivery=on_delivery)
        break
    except BufferError:   # local queue full (100 000 messages): let the broker catch up, then retry
        producer.poll(1)
producer.poll(0)          # serve the delivery callbacks of earlier messages
```
Keyed by station, value as JSON text, the callback attached; a full local queue (`BufferError`) is not a lost message: serve the callbacks, then send the same message again.
</details>

<details><summary>TODO 1.4 answer</summary>

```python
if err is not None:
    failed += 1
    if failed <= 5:
        print(red(f"  delivery failed: {err}"), flush=True)
else:
    delivered += 1
```
`err is None` = stored by the broker.
</details>

### Exercise 1: questions

<details><summary>Q1.1 Why the station id as key</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q1.1": "d"`

Kafka hashes the key to choose the partition, so all messages of a station go to the **same partition**, and Kafka
keeps order **only inside a partition**. The polls of a station therefore stay in time order, which exercises 2 and
3 need (they compare a poll with the previous poll of the same station). Without a key the producer spreads messages
over the partitions: with more than one partition, two polls of a station can be read in the wrong order, and two
consumers of a group would each see half of a station's history (exercise 7).
</details>

<details><summary>Q1.2 What idempotence protects you from</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q1.2": "b"`

A producer that gets no answer in time sends the batch again, but the first send may have arrived (only the answer
was lost): without idempotence the batch is written twice, possibly out of order. With `enable.idempotence=True` the
broker gives the producer an id and numbers its batches, recognises a resent batch and writes it once, in order (it
also means `acks=all`). It does **not** remove duplicates that your **code** sends twice, such as the `*_retry.json`
polls of the replay: for Kafka those are two different sends. The consumers must tolerate them (see Q3.2).
`check.py 1` reads the producer id of every batch in the broker's log: `-1` means "not idempotent".
</details>

<details><summary>Q1.3 produce() returned: is the message stored?</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q1.3": "c"`

No, not yet. `produce()` only puts the message in a local buffer and returns at once (the client sends batches in
the background, for throughput). The broker's answer comes later, through the **delivery callback**, when you call
`poll()` or `flush()`. Without the callback, refused or lost messages go unnoticed; without `flush()` at the end, the
messages still in the buffer are lost when the script exits.

The buffer is bounded (100 000 messages by default, `queue.buffering.max.messages`). When you produce faster than
the broker answers (`--interval 0`, or a broker that has just started), `produce()` raises `BufferError: Local: Queue
full`. Nothing is lost: call `producer.poll(1)` to let the deliveries come back, then `produce()` the same message
again.
</details>

## Exercise 2

### Exercise 2: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 2.1 answer</summary>

```python
consumer = lab.Consumer({**lab.BASE, "group.id": "station-activity", "auto.offset.reset": "earliest"})
```
Read the topic from the beginning the first time the group runs.
</details>

<details><summary>TODO 2.2 answer</summary>

```python
if sid in last and last[sid] != docks:
    e["delta_docks"] = docks - last[sid]          # > 0: bikes returned, < 0: bikes rented
    # TODO 2.3 (below) goes here, inside the if
```
The first poll of a station only sets the state; an event only when its free docks change.
</details>

<details><summary>TODO 2.3 answer</summary>

```python
    producer.produce("station-activity", key=sid, value=json.dumps(e))
    producer.poll(0)
    events += 1
    if events <= 5:
        print(f"  {e['delta_docks']:+d} docks at station {sid}  ({e['polled_at']})", flush=True)
```
Inside the `if` of TODO 2.2: produce the event, keyed by station.
</details>

### Exercise 2: questions

<details><summary>Q2.1 group.id and auto.offset.reset</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q2.1": 0`

`group.id` names the consumer group. Kafka stores the group's **committed offset** per partition, so a restarted
script resumes where the group stopped, and several scripts in the same group share the partitions.
`auto.offset.reset` applies only when the group has **no** committed offset yet: `earliest` starts at the oldest
message kept, `latest` at the end. With `latest`, this script would wait for new messages and never read the replay
written in exercise 1.
</details>

<details><summary>Q2.2 Restarting the script: what happens to `last`</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q2.2": "a"`

`last` lives in the memory of the process. After a restart the group resumes after its committed offset, but `last`
is empty: the first poll of each station cannot be compared, so up to one change per station is lost (and if the
restart re-reads a few messages, some events are sent twice). Real stream processors keep their state outside the
process: in a compacted Kafka topic keyed by station, re-read at start, or in the fault-tolerant state store of
Kafka Streams, Flink or Spark Structured Streaming (the next lab), saved together with the offsets.
</details>

<details><summary>Q2.3 Why only 24,485 events for 114,000 polls</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q2.3": "d"`

Most polls repeat the previous value of the station (nothing happened in those 5 minutes), and a "changes only"
stream drops them: it is about 5 times smaller. 12,224 events have `delta_docks > 0` (bikes returned) and 12,261 have
`delta_docks < 0` (bikes rented). One station never changes its free docks in the 2 days, so the events cover 199
stations.
</details>

## Exercise 3

### Exercise 3: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 3.1 answer</summary>

```python
def usable(e):
    cap = capacity.get(e["station_id"])
    return (e["is_renting"] == 1 and cap is not None
            and 0 <= e["num_bikes_available"] <= cap and e["num_docks_available"] >= 0)
```
The Day-1 rules: the station rents bikes and the poll is valid.
</details>

<details><summary>TODO 3.2 answer</summary>

```python
if sid in was_empty and was_empty[sid] != empty:
    e["event"] = "BECAME_EMPTY" if empty else "NO_LONGER_EMPTY"
    producer.produce("empty-stations", key=sid, value=json.dumps(e))
    producer.poll(0)
    counts[e["event"]] += 1
    if sum(counts.values()) <= 5:
        print(f"  {e['event']:<16} station {sid}  ({e['polled_at']})", flush=True)
```
A transition = the state differs from the previous usable poll of this station.
</details>

### Exercise 3: questions

<details><summary>Q3.1 Why read velib-stations, not station-activity</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q3.1": "c"`

Exercise 2 forwards a poll only when the free **docks** change. A station can stop being empty without its docks
changing (a bike comes back while a dock goes out of service), so reading `station-activity` would miss transitions.
Reading `velib-stations` again costs nothing: two consumer groups on the same topic each receive every message. One
log, many independent readers: this is the core idea of Kafka.
</details>

<details><summary>Q3.2 What duplicated polls do</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q3.2": 0`

A duplicated poll carries the same number of bikes as the previous one, so the state does not change and no event is
sent: for exact duplicates this step is **idempotent**. A duplicate that arrives **late** (after a newer poll) would
flip the state back and forth and create two false events: the order per station matters, which is why the key is
the station id.
</details>

<details><summary>Q3.3 Why 784 and 770</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q3.3": "b"`

Per station the events alternate, so the two counts differ only by how the stations start and end: 16 stations are
still empty at the end of the 2 days (their last event is `BECAME_EMPTY`), and 2 stations were already empty at their
first usable poll (their first event is `NO_LONGER_EMPTY`): 784 − 770 = 16 − 2 = 14. These are the numbers of the
Day-1 PySpark lab: same data, same rules, batch or stream.
</details>

## Exercise 4

### Exercise 4: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 4.1 answer</summary>

```python
consumer = lab.Consumer({**lab.BASE, "group.id": "alerts", "auto.offset.reset": "earliest"})
```
From the beginning: the events are already in the topic (Q4.1: `latest` in production).
</details>

<details><summary>TODO 4.2 answer</summary>

```python
if e["event"] == "BECAME_EMPTY":
    name = names.get(e["station_id"], "unknown station")
    line = f"ALERT {e['polled_at']} no bike left at {name} (station {e['station_id']})"
    out.write(line + "\n")
    alerts += 1
    if alerts <= 10:
        print(yellow("  " + line), flush=True)
```
Only `BECAME_EMPTY`, with the name of the station.
</details>

### Exercise 4: questions

<details><summary>Q4.1 earliest or latest for an alert service</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q4.1": "d"`

`latest`: when the alert service is deployed for the first time it must not send two days of old alerts; only what
happens from now on matters. In the lab we use `earliest` because the events are already in the topic. Once the group
has committed offsets the setting no longer matters: a restart resumes where the group stopped.
</details>

<details><summary>Q4.2 Station names that change</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q4.2": "a"`

A dict loaded once is fine for a small table that rarely changes. If it changes while the stream runs, make the table
itself a stream: a compacted topic `station-info` keyed by station id, which the alert service reads into its table
and keeps up to date, and joins with the events = a **stream-table join** (a KTable in Kafka Streams, a join with a
reloaded table in Spark).
</details>

## Exercise 5

### Exercise 5: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 5.1 answer</summary>

```python
def contract_error(raw):
    if raw is None:
        return "empty message"                       # a message with no value (a tombstone, or a mistake)
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return "not UTF-8"
    try:
        e = json.loads(text)
    except ValueError:                               # json.JSONDecodeError is a ValueError
        return "not JSON"
    if not isinstance(e, dict):
        return "not a JSON object"
    for f, t in FIELDS.items():
        if f not in e:
            return f"missing field {f}"
        # bool is a subclass of int in Python: True would pass isinstance(x, int), so refuse it explicitly
        if not isinstance(e[f], t) or isinstance(e[f], bool):
            return f"wrong type for {f}"
    if e["station_id"] == "":
        return "empty station_id"
    if e["num_bikes_available"] < 0 or e["num_docks_available"] < 0:
        return "negative count"
    if e["is_renting"] not in (0, 1):
        return "is_renting must be 0 or 1"
    return None
```
`None` if the bytes are a valid station message, else the reason. It never raises.
</details>

<details><summary>TODO 5.2 answer</summary>

```python
producer.produce("velib-clean", key=m.key(), value=m.value())
clean += 1
```
Forward unchanged: same key, same bytes.
</details>

<details><summary>TODO 5.3 answer</summary>

```python
producer.produce("velib-dlq", key=m.key(), value=m.value(),
                 headers={"error": why, "source": f"{m.topic()}/{m.partition()}/{m.offset()}"})
bad += 1
print(yellow(f"  to DLQ  {m.topic()}[{m.partition()}]@{m.offset()}: {why}"), flush=True)
```
To the dead-letter topic: the original bytes + why + where, in headers.
</details>

### Exercise 5: questions

<details><summary>Q5.1 How many dead letters, and where from</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q5.1": 16`

16, not 14: the 14 planted messages, plus 2 polls of the dataset itself that carry a **negative** count (the same
ones the Day-1 PySpark lab rejects). The contract catches real defects of the source, not only typing mistakes.
</details>

<details><summary>Q5.2 Stop, skip or dead-letter</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q5.2": "c"`

**Stop** (crash): nothing is lost, but the whole pipeline waits for a human, and every restart crashes again on the
same message (a "poison pill"). **Skip** (log and drop): the pipeline flows but the data is silently lost.
**Dead-letter**: the pipeline flows **and** the bad message is kept with why and where, so that someone can fix the
cause and replay it. A DLQ is useful only if it is **watched**: alert when it grows (like the lag of exercise 8).
Kafka Connect offers the same: `errors.tolerance=all` + `errors.deadletterqueue.topic.name`.
</details>

<details><summary>Q5.3 Why keep the bad bytes unchanged</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q5.3": "b"`

A message that is not UTF-8 or not JSON cannot be "fixed" without guessing and losing information: keep the original
bytes, and put the metadata (reason, source topic/partition/offset) in headers, next to the untouched payload. In a
real platform the contract lives in a **schema registry** (Avro, Protobuf or JSON Schema): producers are checked when
they write, so most bad messages never reach the topic, and the DLQ catches the rest.
</details>

## Exercise 6

### Exercise 6: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 6.1 answer</summary>

```python
consumer = lab.Consumer({**lab.BASE, "group.id": "archive", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
```
We decide WHEN the position is saved, and it only covers lines already in the file.
</details>

<details><summary>TODO 6.2 answer</summary>

```python
out.write(json.dumps(line, ensure_ascii=False) + "\n")
out.flush()
consumer.store_offsets(message=m)
uncommitted += 1
written += 1
if uncommitted >= 1000:
    commit()
```
In this order: the line is in the file, THEN the message counts as done, and the position is saved every 1,000 lines (the given crash test comes after).
</details>

### Exercise 6: questions

<details><summary>Q6.1 The default commit settings and a crash</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q6.1": "a"`

By default the client stores the offset of a message as soon as `poll()` returns it and commits in the background
every 5 s, whether you have processed the message or not. A crash after a commit but before your write **loses** the
message (at most once); a crash after your write but before the next commit makes you process it again. With
`enable.auto.offset.store=False` + `store_offsets()` after the write and `enable.auto.commit=False` + `commit()`, the
saved position only covers lines already in the file: **at least once**, never a lost line.
</details>

<details><summary>Q6.2 How many lines written twice after the crash</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q6.2": 500`

**500** offsets. The crash comes after 30,500 lines; the last commit was at 30,000 (commits every 1,000 lines). The
restarted archive starts at that **committed** offset, which is before the last line written before the crash: the
500 lines between the two are written again (the file holds 114,500 lines for 114,000 messages). Duplicates, but no
gap. If you ran the crash test more than once, `check.py 6` prints your own number and accepts it. A reader of the
archive deduplicates on `(partition, offset)`, which is why every line carries them. (Exactly once needs more:
Kafka transactions, or an idempotent sink that overwrites by key.)
</details>

<details><summary>Q6.3 Why the restart waited</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q6.3": "d"`

A crashed process never says goodbye: the broker still believes the dead member owns the partition until its session
times out (45 s by default), and only then gives the partition to the new member. Ctrl+C runs the `finally:` block,
which calls `consumer.close()`: the member leaves the group at once and the partition is handed over immediately.
</details>

## Exercise 7

### Exercise 7: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 7.1 answer</summary>

```python
consumer = lab.Consumer({**lab.BASE, "group.id": "activity-board", "auto.offset.reset": "earliest",
                         "group.protocol": "consumer"})
```
The consumer group protocol of KIP-848.
</details>

<details><summary>TODO 7.2 answer</summary>

```python
def on_assign(consumer, partitions):
    got = sorted(p.partition for p in partitions)
    owned.update(got)
    ever.update(got)
    if got:
        print(green(f"  [{a.name}] + partitions {got}   now owns {sorted(owned)}"), flush=True)
```
Record the partitions this member gets, now and ever.
</details>

### Exercise 7: questions

<details><summary>Q7.1 What group.protocol=consumer changes</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q7.1": "c"`

It is the consumer group protocol of KIP-848, production-ready since Kafka 4.0. The **broker** computes the
assignment and changes it **incrementally**: when B joins, A gives back only the partitions B gets and keeps reading
the others. With the classic protocol, every member stopped, gave everything back and waited while one client
computed a new assignment ("stop-the-world" rebalance). Group settings such as the session timeout and the assignor
now live on the broker.
</details>

<details><summary>Q7.2 The 4th member with 3 partitions</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q7.2": 0`

It gets nothing and stays idle: a partition is read by at most one member of a group, so the partition count is the
maximum parallelism of a group. Choose it for the peak number of readers you expect; adding partitions later changes
which partition each key goes to (Q7.3), which breaks the per-key order for a while.
</details>

<details><summary>Q7.3 Why per-station state is safe here</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q7.3": "b"`

The key decides the partition (a hash of the key, modulo the number of partitions), so all events of a station are in
**one** partition, read by **one** member, in order: that member sees the whole history of its stations. It breaks
if messages have no key, if the partition count changes, or if two producers hash differently: this Python client
(librdkafka) uses CRC32 by default and the Java client murmur2, so a mixed team sets `partitioner=murmur2_random` on
the librdkafka side.
</details>

## Exercise 8

### Exercise 8: TODO answers

Tried Hint 1 and Hint 2 under the exercise in `README.md` first? Then open the answer of one TODO.

<details><summary>TODO 8.1 answer</summary>

```python
groups = sorted(g.group_id for g in admin.list_consumer_groups().result(timeout=10).valid)
```
Every consumer group of the cluster.
</details>

<details><summary>TODO 8.2 answer</summary>

```python
for g in groups:
    res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)])[g].result()
    for tp in sorted(res.topic_partitions, key=lambda x: (x.topic, x.partition)):
        if tp.offset < 0:
            continue
        # TODO 8.3 (below) goes here, inside the inner for
```
The committed offsets of the group; an offset below 0 = nothing committed on that partition.
</details>

<details><summary>TODO 8.3 answer</summary>

```python
        lo, hi = probe.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=10)
        rows.append((g, tp.topic, tp.partition, tp.offset, hi, hi - tp.offset))
```
The end of the partition (high watermark) and the lag.
</details>

### Exercise 8: questions

<details><summary>Q8.1 A lag that grows, a lag at 0</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q8.1": "a"`

Lag = end offset (high watermark) − committed offset, per partition: what the group still has to read. A lag that
**grows** means the consumers are slower than the producers: add members (up to the number of partitions) or make
them faster. A lag at 0 means they keep up; it does not mean "finished": a stream never ends, the next poll of the
feed adds messages.
</details>

<details><summary>Q8.2 Why the monitor joins no group</summary>
<!-- answer: written -->

**In `my_answers.py`:** `"Q8.2": "d"`

Monitoring must never change what it observes. Joining a watched group would trigger a rebalance and steal
partitions; committing would move the group's position and skip messages. The monitor reads committed offsets with
the AdminClient and end offsets with `get_watermark_offsets`, and commits nothing. Ops tools (the
`kafka-consumer-groups.sh` CLI, Kafka UIs, Prometheus exporters) work the same way.
</details>
