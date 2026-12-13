# Kafka lab: answers to the questions

Open an answer **after** you tried. One answer per question id of `README.md`.

## Exercise 0

<details><summary>Q0.1 Leader, Replicas, Isr, replication factor 1</summary>
<!-- answer: written -->

Each partition has a **leader** (the broker that serves its reads and writes), a list of **replicas** (the brokers
that hold a copy) and the **ISR**, the in-sync replicas (the copies that are up to date). With one broker, every
partition shows `Leader: 1 Replicas: 1 Isr: 1`. Replication factor 1 = a single copy: if that disk is lost, the data
is lost. Production clusters use 3 copies (and `min.insync.replicas=2` so that a write is acknowledged by two of them).
</details>

<details><summary>Q0.2 Reading twice gives the same messages</summary>
<!-- answer: written -->

Reading does not delete. A topic is a **log**: messages stay until the retention limit (7 days by default, or a size
limit), and every reader keeps its own position (offset). Many independent readers can read the same data, and a
reader can **replay** from the start. In a classic queue, a message is gone once one reader has taken it.
</details>

<details><summary>Q0.3 Why refuse to create unknown topics</summary>
<!-- answer: written -->

With automatic creation, a typo (`velib-statons`) silently creates a new, empty topic with default settings (1
partition, default retention): the producer writes into the wrong place and nobody notices. Creating topics on
purpose also makes you choose the partition count and the replication factor, which are hard to change later.
</details>

## Exercise 1

<details><summary>Q1.1 Why the station id as key</summary>
<!-- answer: written -->

Kafka hashes the key to choose the partition, so all messages of a station go to the **same partition**, and Kafka
keeps order **only inside a partition**. The polls of a station therefore stay in time order, which exercises 2 and
3 need (they compare a poll with the previous poll of the same station). Without a key the producer spreads messages
over the partitions: with more than one partition, two polls of a station can be read in the wrong order, and two
consumers of a group would each see half of a station's history (exercise 7).
</details>

<details><summary>Q1.2 What idempotence protects you from</summary>
<!-- answer: written -->

A producer that gets no answer in time sends the batch again, but the first send may have arrived (only the answer
was lost): without idempotence the batch is written twice, possibly out of order. With `enable.idempotence=True` the
broker gives the producer an id and numbers its batches, recognises a resent batch and writes it once, in order (it
also means `acks=all`). It does **not** remove duplicates that your **code** sends twice, such as the `*_retry.json`
polls of the replay: for Kafka those are two different sends. The consumers must tolerate them (see Q3.2).
`check.py 1` reads the producer id of every batch in the broker's log: `-1` means "not idempotent".
</details>

<details><summary>Q1.3 produce() returned: is the message stored?</summary>
<!-- answer: written -->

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

<details><summary>Q2.1 group.id and auto.offset.reset</summary>
<!-- answer: written -->

`group.id` names the consumer group. Kafka stores the group's **committed offset** per partition, so a restarted
script resumes where the group stopped, and several scripts in the same group share the partitions.
`auto.offset.reset` applies only when the group has **no** committed offset yet: `earliest` starts at the oldest
message kept, `latest` at the end. With `latest`, this script would wait for new messages and never read the replay
written in exercise 1.
</details>

<details><summary>Q2.2 Restarting the script: what happens to `last`</summary>
<!-- answer: written -->

`last` lives in the memory of the process. After a restart the group resumes after its committed offset, but `last`
is empty: the first poll of each station cannot be compared, so up to one change per station is lost (and if the
restart re-reads a few messages, some events are sent twice). Real stream processors keep their state outside the
process: in a compacted Kafka topic keyed by station, re-read at start, or in the fault-tolerant state store of
Kafka Streams, Flink or Spark Structured Streaming (the next lab), saved together with the offsets.
</details>

<details><summary>Q2.3 Why only 24,485 events for 114,000 polls</summary>
<!-- answer: written -->

Most polls repeat the previous value of the station (nothing happened in those 5 minutes), and a "changes only"
stream drops them: it is about 5 times smaller. 12,224 events have `delta_docks > 0` (bikes returned) and 12,261 have
`delta_docks < 0` (bikes rented). One station never changes its free docks in the 2 days, so the events cover 199
stations.
</details>

## Exercise 3

<details><summary>Q3.1 Why read velib-stations, not station-activity</summary>
<!-- answer: written -->

Exercise 2 forwards a poll only when the free **docks** change. A station can stop being empty without its docks
changing (a bike comes back while a dock goes out of service), so reading `station-activity` would miss transitions.
Reading `velib-stations` again costs nothing: two consumer groups on the same topic each receive every message. One
log, many independent readers: this is the core idea of Kafka.
</details>

<details><summary>Q3.2 What duplicated polls do</summary>
<!-- answer: written -->

A duplicated poll carries the same number of bikes as the previous one, so the state does not change and no event is
sent: for exact duplicates this step is **idempotent**. A duplicate that arrives **late** (after a newer poll) would
flip the state back and forth and create two false events: the order per station matters, which is why the key is
the station id.
</details>

<details><summary>Q3.3 Why 784 and 770</summary>
<!-- answer: written -->

Per station the events alternate, so the two counts differ only by how the stations start and end: 16 stations are
still empty at the end of the 2 days (their last event is `BECAME_EMPTY`), and 2 stations were already empty at their
first usable poll (their first event is `NO_LONGER_EMPTY`): 784 − 770 = 16 − 2 = 14. These are the numbers of the
Day-1 PySpark lab: same data, same rules, batch or stream.
</details>

## Exercise 4

<details><summary>Q4.1 earliest or latest for an alert service</summary>
<!-- answer: written -->

`latest`: when the alert service is deployed for the first time it must not send two days of old alerts; only what
happens from now on matters. In the lab we use `earliest` because the events are already in the topic. Once the group
has committed offsets the setting no longer matters: a restart resumes where the group stopped.
</details>

<details><summary>Q4.2 Station names that change</summary>
<!-- answer: written -->

A dict loaded once is fine for a small table that rarely changes. If it changes while the stream runs, make the table
itself a stream: a compacted topic `station-info` keyed by station id, which the alert service reads into its table
and keeps up to date, and joins with the events = a **stream-table join** (a KTable in Kafka Streams, a join with a
reloaded table in Spark).
</details>

## Exercise 5

<details><summary>Q5.1 How many dead letters, and where from</summary>
<!-- answer: written -->

16, not 14: the 14 planted messages, plus 2 polls of the dataset itself that carry a **negative** count (the same
ones the Day-1 PySpark lab rejects). The contract catches real defects of the source, not only typing mistakes.
</details>

<details><summary>Q5.2 Stop, skip or dead-letter</summary>
<!-- answer: written -->

**Stop** (crash): nothing is lost, but the whole pipeline waits for a human, and every restart crashes again on the
same message (a "poison pill"). **Skip** (log and drop): the pipeline flows but the data is silently lost.
**Dead-letter**: the pipeline flows **and** the bad message is kept with why and where, so that someone can fix the
cause and replay it. A DLQ is useful only if it is **watched**: alert when it grows (like the lag of exercise 8).
Kafka Connect offers the same: `errors.tolerance=all` + `errors.deadletterqueue.topic.name`.
</details>

<details><summary>Q5.3 Why keep the bad bytes unchanged</summary>
<!-- answer: written -->

A message that is not UTF-8 or not JSON cannot be "fixed" without guessing and losing information: keep the original
bytes, and put the metadata (reason, source topic/partition/offset) in headers, next to the untouched payload. In a
real platform the contract lives in a **schema registry** (Avro, Protobuf or JSON Schema): producers are checked when
they write, so most bad messages never reach the topic, and the DLQ catches the rest.
</details>

## Exercise 6

<details><summary>Q6.1 The default commit settings and a crash</summary>
<!-- answer: written -->

By default the client stores the offset of a message as soon as `poll()` returns it and commits in the background
every 5 s, whether you have processed the message or not. A crash after a commit but before your write **loses** the
message (at most once); a crash after your write but before the next commit makes you process it again. With
`enable.auto.offset.store=False` + `store_offsets()` after the write and `enable.auto.commit=False` + `commit()`, the
saved position only covers lines already in the file: **at least once**, never a lost line.
</details>

<details><summary>Q6.2 The lines written twice after the crash</summary>
<!-- answer: written -->

The restarted archive starts at the last **committed** offset (a multiple of 1,000 here), which is before the last
line written before the crash: the lines between the two are written again. Duplicates, but no gap. A reader of the
archive deduplicates on `(partition, offset)`, which is why every line carries them. (Exactly once needs more:
Kafka transactions, or an idempotent sink that overwrites by key.)
</details>

<details><summary>Q6.3 Why the restart waited</summary>
<!-- answer: written -->

A crashed process never says goodbye: the broker still believes the dead member owns the partition until its session
times out (45 s by default), and only then gives the partition to the new member. Ctrl+C runs the `finally:` block,
which calls `consumer.close()`: the member leaves the group at once and the partition is handed over immediately.
</details>

## Exercise 7

<details><summary>Q7.1 What group.protocol=consumer changes</summary>
<!-- answer: written -->

It is the consumer group protocol of KIP-848, production-ready since Kafka 4.0. The **broker** computes the
assignment and changes it **incrementally**: when B joins, A gives back only the partitions B gets and keeps reading
the others. With the classic protocol, every member stopped, gave everything back and waited while one client
computed a new assignment ("stop-the-world" rebalance). Group settings such as the session timeout and the assignor
now live on the broker.
</details>

<details><summary>Q7.2 The 4th member with 3 partitions</summary>
<!-- answer: written -->

It gets nothing and stays idle: a partition is read by at most one member of a group, so the partition count is the
maximum parallelism of a group. Choose it for the peak number of readers you expect; adding partitions later changes
which partition each key goes to (Q7.3), which breaks the per-key order for a while.
</details>

<details><summary>Q7.3 Why per-station state is safe here</summary>
<!-- answer: written -->

The key decides the partition (a hash of the key, modulo the number of partitions), so all events of a station are in
**one** partition, read by **one** member, in order: that member sees the whole history of its stations. It breaks
if messages have no key, if the partition count changes, or if two producers hash differently: this Python client
(librdkafka) uses CRC32 by default and the Java client murmur2, so a mixed team sets `partitioner=murmur2_random` on
the librdkafka side.
</details>

## Exercise 8

<details><summary>Q8.1 A lag that grows, a lag at 0</summary>
<!-- answer: written -->

Lag = end offset (high watermark) − committed offset, per partition: what the group still has to read. A lag that
**grows** means the consumers are slower than the producers: add members (up to the number of partitions) or make
them faster. A lag at 0 means they keep up; it does not mean "finished": a stream never ends, the next poll of the
feed adds messages.
</details>

<details><summary>Q8.2 Why the monitor joins no group</summary>
<!-- answer: written -->

Monitoring must never change what it observes. Joining a watched group would trigger a rebalance and steal
partitions; committing would move the group's position and skip messages. The monitor reads committed offsets with
the AdminClient and end offsets with `get_watermark_offsets`, and commits nothing. Ops tools (the
`kafka-consumer-groups.sh` CLI, Kafka UIs, Prometheus exporters) work the same way.
</details>
