# Kafka lab: the Vélib' stations as a stream

**You build a small real-time pipeline on Apache Kafka 4.4**: the 200 bike stations of the Day-1 dataset are polled
every 5 minutes for 2 days (570 polls). Python only (`confluent-kafka`), one Kafka broker in Docker.

**Duration:** about 2 h 15 for the 9 exercises · **core path:** exercises 0 to 3 (about 1 h) · **alone or in pairs** ·
**not graded**: `check.py` tells you when each exercise and each answer is right.

**What you will be able to do** at the end (core = the first three lines):
1. **Create and inspect** Kafka topics from the command line and **explain** what partitions, leaders and replicas mean for your data (Ex. 0, Q0.1–Q0.3).
2. **Write** a keyed, idempotent producer and **explain** what the key, idempotence, the delivery callback and `flush()` guarantee, and what they do not (Ex. 1, Q1.1–Q1.3).
3. **Build** consume-transform-produce jobs that keep state per station, and **explain** where that state lives and what happens to it on a restart (Ex. 2–4, Q2.1–Q4.2).
4. **Make** a consumer robust: **justify** stop / skip / dead-letter for bad messages and **commit** offsets only after the write, then **handle** the duplicates of a crash (Ex. 5–6, Q5.1–Q6.3).
5. **Scale** a consumer group, **monitor** its lag, and **choose** a partition count from what you observed (Ex. 7–8, Q7.1–Q8.2).

```text
                    ex1_ingest.py                ex2_station_activity.py             ex7_scale_out.py A, B, C…
 Vélib' feed ────────────────────▶ velib-stations ─────────────────────▶ station-activity ─────────────▶ group activity-board
 (2-day replay,                    (1 partition)                         (3 partitions)                  (members share partitions)
  or live)                              │
                                        ├── ex3_empty_stations.py ──▶ empty-stations ── ex4_alerts.py ──▶ alerts.txt
                                        └── ex6_archive.py ──────────▶ archive/velib-stations.jsonl

 feed_mixed.py ──▶ velib-mixed ── ex5_validate.py ──┬──▶ velib-clean      ex8_lag.py: the lag of every consumer group
                                                    └──▶ velib-dlq
```

| # | Exercise | You write | Time | Path |
|---|---|---|---|---|
| 0 | Topics from the command line | 5 commands | 10 min | core |
| 1 | Ingest: a keyed, idempotent producer | `ex1_ingest.py` | 15 min | core |
| 2 | Station activity: consume, transform, produce | `ex2_station_activity.py` | 20 min | core |
| 3 | Empty stations: state per station | `ex3_empty_stations.py` | 15 min | core |
| 4 | Alerts with station names | `ex4_alerts.py` | 10 min | go further |
| 5 | Validate at the door: dead-letter queue | `ex5_validate.py` | 15 min | go further |
| 6 | Archive: commit after write, crash test | `ex6_archive.py` | 15 min | go further |
| 7 | Scale out a consumer group (KIP-848) | `ex7_scale_out.py` | 15 min | go further |
| 8 | Lag monitor | `ex8_lag.py` | 10 min | go further |

## How this lab works (4 scripts)
Everything happens in this `student/` folder, in a terminal with the venv active.

| Script | What it does |
|---|---|
| `check_env.py` | setup check: prints **READY** when you can start |
| `exN_….py` | the exercise. Each file runs as it is; your part is the lines marked `# TODO N.k` |
| `check.py` | `check.py N` checks exercise N on the broker and your answers in `my_answers.py`: ✓ / ✗ with a hint, then `Exercise N: x / y checks right · w wrong, u not reached, e not answered` and, on a new line, `Exercise N: z% right · ✓ done, go to exercise N+1` or `… ✗ not done yet: …` (z counts right checks only). Without a number: the whole lab with a progress bar |
| `catchup.py` | `catchup.py N`: stuck or behind? puts the broker in the state where exercise N starts (asks first, never touches your code) |

Each exercise script also checks its input when it starts and offers the catch-up if something is missing.
Consumers run until you press **Ctrl+C**; they print `✓ caught up` when they have read everything.

**Hints:** under each exercise, every TODO has two folded hints: **Hint 1** says where to look (the setting, the
method, a link to the `confluent-kafka` documentation), **Hint 2** gives the shape of the code with `___` blanks.
Open them one at a time. The full answer of each TODO is folded in `ANSWERS.md`.

**Questions:** answer each one in `my_answers.py` (open it next to this file). Under each question a line `→ …` says
exactly what to write, with an example that is never the answer: one letter in quotes for a multiple choice (the
options are in `my_answers.py`), a whole number without quotes for a count. `check.py N` tells you right or wrong
(never the answer) and counts it in the progress line. `ANSWERS.md` explains every answer: open it after you tried.

---

## Setup (15 min, at home before the session)
> **Your laptop cannot do it?** Route 2 is **GitHub Codespaces**, in the browser, same commands and same check: on the page of the
> student repository, *Code > Codespaces > Create codespace on main*, then in its terminal:
>
> ```bash
> bash .devcontainer/setup_lab.sh kafka-lab-velib-2027
> ```
>
> then the `cd` and `source` lines it prints (README of the student repository, §2; stop the codespace when you
> are done).

You need **Docker** (Docker Desktop, or Docker Engine with Compose; give Docker at least 4 GB of memory) and
**Python 3.10 or newer**. Windows: work in the Ubuntu (WSL 2) terminal.

**1. Python first**: check the version, then create and activate the venv, *before* any `pip install`.
```bash
cd kafka-lab-velib-2027/student
python3 --version                  # 3.10 or newer. Stock macOS python3 is 3.9: brew install python@3.12, then use python3.12
python3 -m venv .venv              # older python3? python3.12 -m venv .venv   ·   Ubuntu: sudo apt install python3-venv first
source .venv/bin/activate          # your prompt now starts with (.venv)
```
**2. The Kafka client** (inside the venv):
```bash
pip install -r requirements.txt
```
**3. The broker** (Compose finds `docker-compose.yml` in the folder above; from `student/` or from the lab folder it is the
same Compose project `kafka-lab`, so the same container `kafka`):
```bash
docker compose up -d               # first time: downloads apache/kafka:4.4.0 (about 400 MB)
docker ps                          # a container named kafka, status Up
```
**4. The dataset** (the same one as the Day-1 PySpark lab):
```bash
python -m zipfile -e velib-lab-data.zip data
```
**5. The check:**
```bash
python check_env.py                # must end with READY
```
```text
Kafka lab: setup check
  ✓ Python 3.12.9
  ✓ running inside a virtual environment
  ✓ confluent-kafka 2.16.2 (librdkafka 2.16.0)
  ✓ container kafka: Up 5 seconds
  ✓ broker answers at 127.0.0.1:9092
  ✓ produce + consume round trip
  ✓ dataset: 573 JSON files in data/raw

READY for the Kafka lab. Next: exercise 0 in README.md.
```
Every ✗ comes with the command that fixes it. Common cases:
- `! N other running container(s), not of this lab`: other Docker stacks (another lab, an old project) share Docker's
  memory with the broker. `check_env.py` lists them with their memory and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them. To stop them without the question:
  ```bash
  python check_env.py --yes
  ```
- `container name "/kafka" is already in use`: a container called `kafka` already exists, made by another folder, an
  older copy of this lab or another stack. `check_env.py` looks at it and prints the one command that fits. This
  lab's broker, only stopped (topics kept):
  ```bash
  docker start kafka
  ```
  An older copy of this broker (its old topics stay in its own volume; `catchup.py N` refills yours):
  ```bash
  docker rm -f kafka
  ```
  Another stack's container (nothing deleted):
  ```bash
  docker rename kafka kafka-other
  ```
- `port is already allocated`: another Kafka runs on this laptop. Find it, then stop it with the name it shows:
  ```bash
  docker ps -a
  docker stop <name>
  ```
- Each new terminal: go into `student/` and activate the venv again:
  ```bash
  cd kafka-lab-velib-2027/student
  source .venv/bin/activate
  ```
- At the end of the day (keeps the topics):
  ```bash
  docker compose down
  ```
  To start again from zero (deletes the topics):
  ```bash
  docker compose down -v
  ```

---

## How each exercise reads
Every exercise is written as a teacher would say it: what we build and why, each new word defined where it first
appears, the TODOs to fill and the commands to run, then what you should see *before* you run the checker. Then the
folded **hints**, the **Check** and the **Questions** (answered in `my_answers.py`).

## Exercise 0: topics from the command line (10 min)
Before any Python, you create the four topics of the lab yourself and send your first messages by hand, so that you
see what a topic, a partition and an offset are. A **topic** is a named log of messages; it is cut into one or more
**partitions**, each one ordered, append-only file. Every message gets an **offset**, its position in its partition
(0, 1, 2…), which never changes once written. The partitions live on a **broker**, the Kafka server that stores them:
here one broker, in the container `kafka`.

When you create a topic you choose its **replication factor**: how many brokers keep a copy of each partition (1 here:
one broker, one copy). The `--describe` output then names, for each partition, its **leader** (the broker that serves
the partition), its **replicas** (the brokers that hold a copy) and its **ISR**, the *in-sync replicas* (the copies
that are up to date). Kafka ships CLI tools in the container: every command below starts with
`docker exec kafka /opt/kafka/bin/<tool>.sh --bootstrap-server localhost:9092` (inside the container the broker is
`localhost:9092`). This broker does **not** create topics automatically: you choose the partitions and the
replication factor.

1. Create the three topics of the pipeline and a scratch topic:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic velib-stations   --partitions 1 --replication-factor 1
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic station-activity --partitions 3 --replication-factor 1
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic empty-stations   --partitions 1 --replication-factor 1
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic hello            --partitions 1 --replication-factor 1
   ```
2. List them, and describe the one with 3 partitions:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic station-activity
   ```
3. Type a few lines into `hello` (one message per line; stop with **Ctrl+C**):
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic hello
   ```
4. Read them back, then run the same command a second time (stop with **Ctrl+C**):
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hello --from-beginning
   ```

After step 1 you should see `Created topic velib-stations.` and the same line for the three others. Step 2 prints the
four names (`empty-stations`, `hello`, `station-activity`, `velib-stations`), then `PartitionCount: 3	ReplicationFactor: 1`
and three lines `Partition: 0` / `1` / `2`, each with `Leader: 1	Replicas: 1	Isr: 1`. Step 4 prints one information
line about "KIP-848" (not an error: you use that protocol in exercise 7), the lines you typed, then
`Processed a total of N messages`; the second run prints **the same messages again**.

<details><summary>Exercise 0 · Hint 1</summary>

The four commands of step 1 differ only by `--topic` and `--partitions`: copy them as they are. A typo in a topic name
creates nothing (auto-creation is off): `--list` shows what really exists.
</details>
<details><summary>Exercise 0 · Hint 2</summary>

A topic created with the wrong partition count cannot shrink: delete it, then create it again.
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic station-activity
```
</details>

**Check** (5 checks + your 3 answers; then `Exercise 0: 100% right · ✓ done, go to exercise 1`):
```bash
python check.py 0
```

**Questions** (answer in `my_answers.py`)
- **Q0.1** In the `--describe` output, what are `Leader`, `Replicas` and `Isr`? What does replication factor 1 mean for your data? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q0.2** You read `hello` twice and got the same messages twice. What does that tell you about Kafka, compared with a classic message queue? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q0.3** Why is it a good thing that this broker refuses to create a topic that does not exist? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*

---

## Exercise 1: ingest, a keyed and idempotent producer (15 min)
Now we put the Vélib' feed into Kafka: `ex1_ingest.py` sends **one message per station per poll** to
`velib-stations`, keyed by station, so that every later job reads the same ordered stream. The reading of the feed is
given (`lab.read_polls`): by default it replays the 2 days of the dataset, 570 polls of 200 stations, in about a
minute. You write the producer side.

The **producer** is the client that writes messages: `producer = Producer({"bootstrap.servers": ...})` (the starter
builds it from `lab.BASE`). You send a message with
**`producer.produce(topic, key=..., value=..., on_delivery=callback)`**; key and value are bytes or text, so send the
value as JSON text (`json.dumps(msg)`). The **key** chooses the partition: same key → same partition → the messages
of that key stay **in order**. The send is *asynchronous*: `produce()` puts the message in a buffer and returns at
once. The broker's answer comes later to your **delivery callback**, `callback(err, msg)` (`err is None` = stored),
when you call `producer.poll(0)` or `producer.flush()`; **`flush()`** at the end waits for every answer. Finally, an
**idempotent producer** (the setting `"enable.idempotence": True`) makes the broker recognise a batch the client sends
again after a network timeout, so it is written once and in order. It is **off by default** in this client.

1. Open `ex1_ingest.py` and fill **TODO 1.1** (idempotence), **1.2** (the message), **1.3** (send it), **1.4** (count deliveries).
   The message has exactly these 5 fields (exercise 2 and the next Spark lab read them):
   ```json
   {"station_id": "1055541632", "num_bikes_available": 27, "num_docks_available": 14, "is_renting": 1, "polled_at": "2026-11-16T00:00:00"}
   ```
2. Run it:
   ```bash
   python ex1_ingest.py
   ```
3. Look inside the topic: how many messages, and a few of them:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic velib-stations
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-stations --from-beginning --max-messages 3 --formatter-property print.key=true
   ```

In step 2 you should see a progress line every 50 polls, two `skipped a broken file:` lines
(`…20261116T083500.json`, `…20261117T053500.json`), then this line:
```text
570 polls, 114,000 messages sent to velib-stations: 114,000 delivered
```
"sent" and "delivered" must be equal: "delivered" is counted by your callback. Step 3 prints `velib-stations:0:114000`
(one partition, end offset 114,000), then 3 messages, each `<station id>` + a tab + the JSON of the 5 fields.

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 1: TODO answers").

<details><summary>TODO 1.1 · Hint 1</summary>

A producer **setting**, written in the dict given to `lab.Producer({...})`. Its name starts with `enable.`: find it in the [librdkafka configuration table](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) (column `P` = producer setting) and read its default.
</details>
<details><summary>TODO 1.1 · Hint 2</summary>

```python
producer = lab.Producer({**lab.BASE, "enable.___": ___})
```
</details>

<details><summary>TODO 1.2 · Hint 1</summary>

A plain Python dict with exactly 5 keys. The values come from `s` (one station of the feed: `s["num_bikes_available"]`…), from `sid` (already text) and from `polled_at` (given by the loop).
</details>
<details><summary>TODO 1.2 · Hint 2</summary>

```python
msg = {"station_id": ___,
       "num_bikes_available": s["___"],
       "num_docks_available": s["___"],
       "is_renting": int(s.get("is_renting", 1)),
       "polled_at": ___}
```
</details>

<details><summary>TODO 1.3 · Hint 1</summary>

[`Producer.produce()`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Producer.produce) takes the topic, then `key=`, `value=` and `on_delivery=`. The value is text: `json.dumps(msg)`. Then `producer.poll(0)` serves the callbacks.
</details>
<details><summary>TODO 1.3 · Hint 2</summary>

```python
while True:
    try:
        producer.produce(___, key=___, value=json.dumps(___), on_delivery=on_delivery)
        break
    except BufferError:          # local queue full: let the broker answer, then send again
        producer.poll(1)
producer.poll(0)
```
</details>

<details><summary>TODO 1.4 · Hint 1</summary>

The callback gets `(err, msg)`: `err is None` means the broker stored the message. `global delivered, failed` is already written: add 1 to one of them.
</details>
<details><summary>TODO 1.4 · Hint 2</summary>

```python
if err is not None:
    failed += 1
    if failed <= 5:
        print(red(f"  delivery failed: {___}"))
else:
    ___ += 1
```
</details>


**Check** (5 checks: count, keys, fields, content, idempotent batches read in the broker's log
`569 batches, 0 without a producer id`; + your 3 answers):
```bash
python check.py 1
```
Ran it twice? `velib-stations` then holds 228,000 messages. Empty it (it asks first), then run `ex1_ingest.py` again:
```bash
python catchup.py 1
```

Optional, the real thing: the live Vélib' Métropole feed (open data, about 1,500 stations), polled every 60 s into
another topic, `velib-live`. Create that topic first (like in exercise 0), then:
```bash
python ex1_ingest.py --live --polls 3
```
Your exercise topics keep the replay.

**Questions** (answer in `my_answers.py`)
- **Q1.1** Why is the key the station id? What would go wrong without a key, once a topic has several partitions? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q1.2** What does `enable.idempotence` protect you from, and what does it *not* protect you from? (The replay sends a few polls twice on purpose: the `*_retry.json` files.) (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q1.3** `produce()` returned without error. Is the message stored? Why do you need the callback and `flush()`? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Exercise 2: station activity, consume, transform, produce (20 min)
Polls are snapshots; an "activity board" wants movements. So we read `velib-stations` and send an event to
`station-activity` each time the **free docks** of a station change (`delta_docks` > 0 = bikes returned, < 0 = bikes
rented). This job is a *consume, transform, produce* job: a consumer that is also a producer.

A consumer reads under a name, its **consumer group** (`group.id`). Kafka remembers, per group and per partition, the
**committed offset**: where the group stopped, so a restarted script resumes there. The first time, when there is no
committed offset yet, **`auto.offset.reset`** decides where the group starts: `earliest` = the oldest message,
`latest` (the default) = only new messages. The heart of the script is the **poll loop**: `m = consumer.poll(1.0)`
returns one message or `None`, and you read `m.value()`, `m.key()`, `m.partition()`, `m.offset()`. By default the
client commits the offsets of what `poll()` returned, every 5 s, in the background. To compare a poll with the
previous one, the job keeps **state**, what it must remember between messages (here the previous docks of each
station), in a Python dict.

1. Fill **TODO 2.1** (start from the beginning), **2.2** (compare with the previous poll of the same station),
   **2.3** (send the event, keyed by station).
2. Run it; when it prints `✓ caught up`, press Ctrl+C:
   ```bash
   python ex2_station_activity.py
   ```

You should see events scroll, then the caught-up line:
```text
  +1 docks at station 571923059  (2026-11-16T00:05:00)
  -1 docks at station 570185777  (2026-11-16T00:05:00)
  …
   10,000 polls read  522 events sent
  …
  ✓ caught up: 114,000 polls read  24,485 events sent   (waiting for new messages: Ctrl+C to stop)
```
**24,485** events: far fewer than the 114,000 polls (Q2.3).

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 2: TODO answers").

<details><summary>TODO 2.1 · Hint 1</summary>

One **consumer** setting decides where a group with no committed offset starts: `auto.offset.reset` ([configuration table](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md), column `C`). Its default, `latest`, skips everything already in the topic.
</details>
<details><summary>TODO 2.1 · Hint 2</summary>

```python
"auto.offset.reset": "___",          # inside the dict of lab.Consumer({...})
```
</details>

<details><summary>TODO 2.2 · Hint 1</summary>

Two conditions joined by `and`: the station was seen before (`sid in last`) **and** its free docks changed. The delta is the new docks minus the previous ones.
</details>
<details><summary>TODO 2.2 · Hint 2</summary>

```python
if sid in last and ___ != docks:
    e["delta_docks"] = docks - ___
    # TODO 2.3 goes here, inside the if
```
</details>

<details><summary>TODO 2.3 · Hint 1</summary>

The same `produce()` as in exercise 1 (no callback needed here), to `station-activity`, keyed by the station id. Then `poll(0)` and count.
</details>
<details><summary>TODO 2.3 · Hint 2</summary>

```python
    producer.produce("___", key=___, value=json.dumps(e))
    producer.poll(0)
    events += 1
    if events <= 5:
        print(f"  {e['delta_docks']:+d} docks at station {sid}  ({e['polled_at']})")
```
</details>


**Check** (6 checks: 24,485 events, identical to the expected ones, each station in one partition (199 stations); + your 3 answers):
```bash
python check.py 2
```
Fixed a bug and want to run again from the start? This empties `station-activity` and resets the group (it asks first):
```bash
python catchup.py 2
```

**Questions** (answer in `my_answers.py`)
- **Q2.1** What do `group.id` and `auto.offset.reset` do? How many messages would this script read with `latest`, the first time, after exercise 1?
  → *a whole number, digits only, no quotes, e.g. 57*
- **Q2.2** Stop the script and start it again later. What happens to the dict `last`, and to the events? How do real stream processors keep such state? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q2.3** 114,000 polls in, 24,485 events out. Why so few? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Exercise 3: empty stations, state per station (15 min)
The operator wants to know when a station runs dry. We read `velib-stations` and send `BECAME_EMPTY` when a station
reaches 0 bikes and `NO_LONGER_EMPTY` when it has bikes again, to `empty-stations`, with the same rules as the Day-1
PySpark lab, so the **same numbers: 784 / 770**.

Only a **usable poll** counts (the Day-1 rules): a poll of a station that **rents** (`is_renting == 1`) and is
**valid** (known station, `0 <= bikes <= capacity`, `docks >= 0`); ignore the others completely (no event, no change
of state). The capacities are given (`capacity` dict). An event is sent only on a **transition**, when the state of a
station changes (not empty → empty, or back); the first usable poll of a station only sets its state. This job uses a
second consumer group on the same topic: two groups reading one topic each receive **every** message, so exercise 2 is
not disturbed.

1. Fill **TODO 3.1** (the rules) and **TODO 3.2** (the transition, the event, the send).
2. Run it until `✓ caught up`, then Ctrl+C:
   ```bash
   python ex3_empty_stations.py
   ```

You should see transitions scroll, then the two totals:
```text
  BECAME_EMPTY     station 653190196  (2026-11-16T00:30:00)
  BECAME_EMPTY     station 19941915381  (2026-11-16T01:00:00)
  NO_LONGER_EMPTY  station 19941915381  (2026-11-16T01:10:00)
  …
  ✓ caught up: 114,000 polls read  784 became empty, 770 no longer empty   (waiting for new messages: Ctrl+C to stop)
```

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 3: TODO answers").

<details><summary>TODO 3.1 · Hint 1</summary>

One boolean: the four rules of the docstring joined by `and`. `capacity.get(station_id)` gives `None` for an unknown station.
</details>
<details><summary>TODO 3.1 · Hint 2</summary>

```python
cap = capacity.get(e["station_id"])
return (e["is_renting"] == ___ and cap is not None
        and 0 <= e["num_bikes_available"] <= ___ and e["num_docks_available"] >= ___)
```
</details>

<details><summary>TODO 3.2 · Hint 1</summary>

The same pattern as TODO 2.2, with `was_empty` instead of `last`: seen before **and** the state differs. The event name depends on `empty`.
</details>
<details><summary>TODO 3.2 · Hint 2</summary>

```python
if sid in was_empty and was_empty[sid] != ___:
    e["event"] = "BECAME_EMPTY" if ___ else "NO_LONGER_EMPTY"
    producer.produce("empty-stations", key=sid, value=json.dumps(e))
    producer.poll(0)
    counts[e["event"]] += 1
```
</details>


**Check** (4 checks: 784 + 770, identical to the expected events, and they alternate per station; + your 3 answers):
```bash
python check.py 3
```

**Questions** (answer in `my_answers.py`)
- **Q3.1** Why read `velib-stations` and not the activity events of exercise 2? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q3.2** The replay contains duplicated polls. How many extra events do the exact duplicates create in this exercise?
  → *a whole number, digits only, no quotes, e.g. 57*
- **Q3.3** Why 784 and 770, and not twice the same number? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

**Core path done.** Your progress on the whole lab:
```bash
python check.py
```

---

## Exercise 4: alerts with station names (10 min)
A station id means nothing to a person, so we make the events readable: read `empty-stations` and, for each
`BECAME_EMPTY`, print and append to `alerts.txt` a line with the station's name:
`ALERT 2026-11-16T00:30:00 no bike left at LCL Campus - Place Oscar Niemeyer (station 653190196)`.
This is a **lookup join**: joining a stream with a small static table (the station names, loaded once into a dict).
Think about `auto.offset.reset` again: here you need the events already in the topic.

1. Fill **TODO 4.1** and **4.2**.
2. Run it until `✓ caught up`, then Ctrl+C:
   ```bash
   python ex4_alerts.py
   ```

You should see:
```text
  ALERT 2026-11-16T00:30:00 no bike left at LCL Campus - Place Oscar Niemeyer (station 653190196)
  ALERT 2026-11-16T01:00:00 no bike left at Gare RER - Canadiens (station 19941915381)
  …
  ✓ caught up: 1,554 events read  784 alerts   (waiting for new messages: Ctrl+C to stop)
```
1,554 events read (784 + 770), **784** alerts, and the same 784 lines in `alerts.txt`.

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 4: TODO answers").

<details><summary>TODO 4.1 · Hint 1</summary>

The same setting as TODO 2.1: here the events are already in the topic when the script starts.
</details>
<details><summary>TODO 4.1 · Hint 2</summary>

```python
"auto.offset.reset": "___",
```
</details>

<details><summary>TODO 4.2 · Hint 1</summary>

Test `e["event"]`, look the name up in `names` (with a default), build the line with an f-string, write it with a newline.
</details>
<details><summary>TODO 4.2 · Hint 2</summary>

```python
if e["event"] == "___":
    name = names.get(e["station_id"], "unknown station")
    line = f"ALERT {e['polled_at']} no bike left at {___} (station {e['station_id']})"
    out.write(line + "\n")
    alerts += 1
    if alerts <= 10:
        print(yellow("  " + line))
```
</details>


**Check** (4 checks: 784 alerts with the right times, names and ids; + your 2 answers):
```bash
python check.py 4
```

**Questions** (answer in `my_answers.py`)
- **Q4.1** For a real alert service, would you choose `earliest` or `latest`? Why? What happens once the group has committed? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q4.2** The names are a static file here. What would you do if station names changed while the stream runs? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*

---

## Exercise 5: validate at the door, dead-letter queue (15 min)
Real input is sometimes broken, and one bad message must not stop the pipeline. `velib-mixed` holds station polls with
bad messages slipped in; `ex5_validate.py` sends each message either to `velib-clean` (valid, **unchanged**) or to the
dead-letter queue `velib-dlq` (bad, unchanged, with **why** and **where** in headers), and never crashes.

A message is valid when it respects the **contract** of a station message: the 5 fields of exercise 1 with their types,
both counts >= 0 (no capacity check here), `is_renting` 0 or 1, a non-empty `station_id`. In Python `True` is an
`int`: refuse booleans explicitly. The **dead-letter queue (DLQ)** is a topic where a job parks the messages it cannot
process, so that it can go on and a person can look at them later. Watch the *decoding errors*: `m.value()` is bytes,
or `None` for an empty message, and decoding can fail with `UnicodeDecodeError` or `json.JSONDecodeError` (a
`ValueError`). The why and where travel as **headers**, key/value metadata next to the payload:
`producer.produce(topic, key=…, value=…, headers={"error": "...", "source": "..."})`.

1. Create the topics `velib-mixed`, `velib-clean`, `velib-dlq` and fill `velib-mixed` (given script):
   ```bash
   python feed_mixed.py
   ```
2. Look at a few raw messages around a bad one:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-mixed --partition 0 --offset 69 --max-messages 3
   ```
3. Fill **TODO 5.1** (the contract), **5.2** (forward), **5.3** (dead letter with headers). Run it until `✓ caught up`, then Ctrl+C:
   ```bash
   python ex5_validate.py
   ```
4. Read the dead letters with their headers:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-dlq --from-beginning --formatter-property print.headers=true
   ```

After step 1 you should see three `✓ topic … created` lines and `✓ velib-mixed: 2,014 messages written`. Step 2 shows a
station JSON, then `hello` (offset 70: not JSON), then a station JSON. Step 3 prints one
`to DLQ  velib-mixed[0]@70: not JSON` line per bad message, then
`✓ caught up: 2,014 messages read  1,998 clean, 16 to the DLQ`. Step 4 prints the dead letters like this:
```text
error:not JSON,source:velib-mixed/0/70	hello
error:empty message,source:velib-mixed/0/213	null
error:not a JSON object,source:velib-mixed/0/356	[1, 2, 3]
…
```

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 5: TODO answers").

<details><summary>TODO 5.1 · Hint 1</summary>

Test in the order of the docstring and return the first reason. [`Message.value()`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Message.value) is bytes or `None`; `raw.decode("utf-8")` raises `UnicodeDecodeError`, `json.loads()` raises `ValueError`; `isinstance(True, int)` is `True`, so test `bool` too.
</details>
<details><summary>TODO 5.1 · Hint 2</summary>

```python
if raw is None:
    return "empty message"
try:
    text = raw.decode("utf-8")
except UnicodeDecodeError:
    return "not UTF-8"
try:
    e = json.loads(text)
except ValueError:
    return "not JSON"
if not isinstance(e, dict):
    return "___"
for f, t in FIELDS.items():
    if f not in e:
        return f"missing field {f}"
    if not isinstance(e[f], t) or isinstance(e[f], ___):
        return f"wrong type for {f}"
# then the three value rules: empty station_id, negative count, is_renting not in (0, 1)
return None
```
</details>

<details><summary>TODO 5.2 · Hint 1</summary>

Forward the message **as it came**: `m.key()` and `m.value()` are already bytes, so no `json.dumps()`.
</details>
<details><summary>TODO 5.2 · Hint 2</summary>

```python
producer.produce("velib-clean", key=___, value=___)
clean += 1
```
</details>

<details><summary>TODO 5.3 · Hint 1</summary>

[`produce()`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Producer.produce) also takes `headers=`, a dict of text. The source is built from `m.topic()`, `m.partition()` and `m.offset()`.
</details>
<details><summary>TODO 5.3 · Hint 2</summary>

```python
producer.produce("velib-dlq", key=m.key(), value=m.value(),
                 headers={"error": ___, "source": f"{m.topic()}/{___}/{___}"})
bad += 1
print(yellow(f"  to DLQ  {m.topic()}[{m.partition()}]@{m.offset()}: {why}"))
```
</details>


**Check** (6 checks: the 1,998 valid messages in `velib-clean` unchanged, the 16 bad ones in `velib-dlq` with their headers; + your 3 answers):
```bash
python check.py 5
```

**Questions** (answer in `my_answers.py`)
- **Q5.1** 14 bad messages were planted. How many reach your DLQ? (Then: where do the others come from? See `ANSWERS.md`.)
  → *a whole number, digits only, no quotes, e.g. 57*
- **Q5.2** Stop, skip or dead-letter: compare the three choices for a bad message. What does a DLQ need to be useful? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q5.3** Why copy the bad bytes unchanged instead of "fixing" them? Where would such a contract live in a real platform? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Exercise 6: archive, commit after write (15 min)
We archive `velib-stations` into `archive/velib-stations.jsonl` (one line per message, with its partition and offset)
so that a crash can never **lose** a line: the group's position is saved only after the line is written.

By default the client marks a message as done, it **stores** its offset, as soon as `poll()` returns it, and
**commits** (sends the stored offsets to Kafka) in the background every 5 s. That is *at most once*: a crash between
that commit and your write loses the message. Two settings give you the control back:
`"enable.auto.offset.store": False` stores offsets only when you call `consumer.store_offsets(message=m)`, and
`"enable.auto.commit": False` sends the stored offsets to Kafka only when you call `consumer.commit()`. Then you can
write, *then* store, *then* commit: that is *at least once*, where a crash can only make you write a line twice.

1. Fill **TODO 6.1** (two settings) and **TODO 6.2** (write, flush, store, commit every 1,000 lines).
2. Crash test: the script dies like a `kill -9` after 30,500 lines, half-way between two commits:
   ```bash
   python ex6_archive.py --crash-after 30500
   ```
3. Run it again until `✓ caught up`, then Ctrl+C. It may wait about 45 s before reading: Q6.3.
   ```bash
   python ex6_archive.py
   ```

In step 2 you should see `CRASH after 30,500 lines (no commit, no close)`. Step 3 may first print
`no partition yet: the group is still sharing them out (… up to 45 s …)`, then
`✓ caught up: 84,000 messages read  84,000 lines written`. It counts only this run, not the whole file: the restart
begins at the last commit (30,000), so 500 lines are written twice and the file holds **114,500** lines.

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 6: TODO answers").

<details><summary>TODO 6.1 · Hint 1</summary>

Two consumer settings whose names start with `enable.auto.` ([configuration table](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)); both are `true` by default. One stores offsets, the other commits them.
</details>
<details><summary>TODO 6.1 · Hint 2</summary>

```python
"enable.auto.___": False,
"enable.auto.___": False,
```
</details>

<details><summary>TODO 6.2 · Hint 1</summary>

The order is the whole point: write and flush the line, **then** [`store_offsets(message=m)`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.store_offsets), then the two counters, then `commit()` every 1,000 lines.
</details>
<details><summary>TODO 6.2 · Hint 2</summary>

```python
out.write(json.dumps(line, ensure_ascii=False) + "\n")
out.___()
consumer.store_offsets(message=___)
uncommitted += 1
written += 1
if uncommitted >= ___:
    commit()
```
</details>


**Check** (5 checks: no offset missing, the commit never ahead of the file, and `500 offsets archived twice, none lost`; + your 3 answers):
```bash
python check.py 6
```

**Questions** (answer in `my_answers.py`)
- **Q6.1** What can go wrong with the default commit settings if the script crashes? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q6.2** After your crash test, how many offsets are in the file twice? (Then: why, and how should a reader of the archive handle them? See `ANSWERS.md`.)
  → *a whole number, digits only, no quotes, e.g. 57*
- **Q6.3** Why did the restart wait before reading, and why does Ctrl+C not cause that wait? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Exercise 7: scale out a consumer group (15 min)
One consumer may not keep up, so we share the work: run the same consumer several times in one group on the
**3 partitions** of `station-activity`, and watch Kafka share the partitions between the members, with the new
consumer group protocol of Kafka 4 (**KIP-848**).

Each running consumer of a group is a **member**; in one group, each partition is read by **one** member at a time.
When members join or leave, a **rebalance** moves the partitions between them. With **KIP-848**
(`"group.protocol": "consumer"`), the broker computes the assignment and moves only the partitions that must move; the
others keep flowing. Your script follows the moves through *assign / revoke callbacks*:
`consumer.subscribe([topic], on_assign=f, on_revoke=g)` makes Kafka call `f(consumer, partitions)` when this member
gets partitions and `g(…)` when it loses some (lists of `TopicPartition`, see `p.partition`).

1. Fill **TODO 7.1** (the protocol) and **TODO 7.2** (record and print the partitions you get).
2. Terminal 1, member A:
   ```bash
   python ex7_scale_out.py A
   ```
   A few seconds later, open terminal 2 (in `student/`, venv active, as in the Setup), member B. Watch the `+` and `-` lines:
   ```bash
   python ex7_scale_out.py B
   ```
3. Add C in terminal 3, then D in terminal 4. What does D get? Stop B: what happens to A?
   ```bash
   python ex7_scale_out.py C
   ```
   ```bash
   python ex7_scale_out.py D
   ```
4. When all are `✓ caught up`, stop them all with Ctrl+C (each writes `out/ex7_<name>.json`).

You should see lines like these when B joins:
```text
  [A] + partitions [0, 1, 2]   now owns [0, 1, 2]     (terminal 1, alone)
  [A] - partitions [2]   now owns [0, 1]             (terminal 1, when B joins)
  [B] + partitions [2]   now owns [2]                (terminal 2)
```
A keeps reading partitions 0 and 1 while B joins (only partition 2 moves). Together the members read the 24,485
events of exercise 2, ending with `✓ caught up` in each terminal (partition 0: 8,717, partition 1: 7,547,
partition 2: 8,221; who read which part depends on when each one joined). With 4 members, one owns nothing.

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 7: TODO answers").

<details><summary>TODO 7.1 · Hint 1</summary>

One consumer setting, `group.protocol` ([configuration table](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)): its two values are `classic` (the default) and one other.
</details>
<details><summary>TODO 7.1 · Hint 2</summary>

```python
"group.protocol": "___",
```
</details>

<details><summary>TODO 7.2 · Hint 1</summary>

`partitions` is a list of `TopicPartition`: `p.partition` is the number. `owned` and `ever` are sets: add the numbers to both.
</details>
<details><summary>TODO 7.2 · Hint 2</summary>

```python
got = sorted(p.partition for p in partitions)
owned.___(got)
ever.___(got)
if got:
    print(green(f"  [{a.name}] + partitions {got}   now owns {sorted(owned)}"))
```
</details>


**Check** (4 checks: the KIP-848 protocol, lag 0, at least 2 members that shared the 3 partitions; + your 3 answers):
```bash
python check.py 7
```
Again from the start:
```bash
python catchup.py 7
```

**Questions** (answer in `my_answers.py`)
- **Q7.1** What does `group.protocol=consumer` change compared with the classic rebalance? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*
- **Q7.2** How many partitions does the 4th member get with 3 partitions? What does that tell you about choosing a partition count?
  → *a whole number, digits only, no quotes, e.g. 57*
- **Q7.3** Why can each member keep per-station state safely here? Which change would break it? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Exercise 8: lag monitor (10 min)
Last, we watch the health of the pipeline: `ex8_lag.py` prints, for every consumer group, per partition: committed
offset, end offset, **lag**; this is the first metric ops teams watch on a Kafka platform. The end of a partition is
its **high watermark**, the offset of the next message to be written, and the **lag** is high watermark − committed
offset = how many messages a group has not read yet.

The groups and their offsets come from the **AdminClient**: `admin = lab.admin()`, then `admin.list_consumer_groups()`
and `admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])` (futures: call `.result()`). The ends
come from `probe.get_watermark_offsets(TopicPartition(topic, p))`, which returns `(low, high)` (`probe` is a consumer
of the starter that joins no group: it only asks for offsets).

1. Fill **TODO 8.1–8.3**, then print the table once:
   ```bash
   python ex8_lag.py --once
   ```
2. Watch a lag go down to 0: start the monitor (it refreshes every 2 s)…
   ```bash
   python ex8_lag.py
   ```
   …and in another terminal reset exercise 2, then run it again:
   ```bash
   python catchup.py 2
   python ex2_station_activity.py
   ```
3. The same view from the Kafka CLI:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
   ```

After every exercise you should see all lags at 0 (the `console-consumer-…` groups of exercise 0 may show up too: that
is normal):
```text
GROUP                TOPIC              PARTITION  COMMITTED        END      LAG
activity-board       station-activity           0       8717       8717        0
…
alerts               empty-stations             0       1554       1554        0
station-activity     velib-stations             0     114000     114000        0
…
8 partitions, total lag 0
```
During the replay of exercise 2, the line `station-activity  velib-stations  0` shows a lag that falls from 114000 to 0.

**Stuck on a TODO?** Open the hints one at a time: Hint 1 says where to look, Hint 2 gives the shape of the code with `___` blanks. The full answer of each TODO is folded in `ANSWERS.md` ("Exercise 8: TODO answers").

<details><summary>TODO 8.1 · Hint 1</summary>

The [AdminClient](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#adminclient) method `list_consumer_groups()` returns a future: `.result(timeout=10)` gives an object whose `.valid` list holds one item per group, with a `.group_id`.
</details>
<details><summary>TODO 8.1 · Hint 2</summary>

```python
groups = sorted(g.___ for g in admin.list_consumer_groups().result(timeout=10).___)
```
</details>

<details><summary>TODO 8.2 · Hint 1</summary>

`admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)])` returns a dict `{group id: future}`; the result has `.topic_partitions` (`.topic`, `.partition`, `.offset`). An offset below 0 means nothing committed: skip it.
</details>
<details><summary>TODO 8.2 · Hint 2</summary>

```python
res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)])[g].result()
for tp in res.topic_partitions:
    if tp.offset < ___:
        continue
    # TODO 8.3 goes here, inside the for
```
</details>

<details><summary>TODO 8.3 · Hint 1</summary>

[`get_watermark_offsets()`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.get_watermark_offsets) returns `(low, high)`: the end is `high`, the lag is end minus committed.
</details>
<details><summary>TODO 8.3 · Hint 2</summary>

```python
    lo, hi = probe.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=10)
    rows.append((g, tp.topic, tp.partition, tp.offset, ___, ___))
```
</details>


**Check** (3 checks, it runs your `ex8_lag.py --once` and compares; + your 2 answers):
```bash
python check.py 8
```

**Questions** (answer in `my_answers.py`)
- **Q8.1** What does a lag that grows tell you? A lag that stays at 0: is the job finished? (multiple choice)
  → *ONE letter in quotes, e.g. "c"*
- **Q8.2** Why must a monitor never join the groups it watches nor commit anything? (multiple choice)
  → *ONE letter in quotes, e.g. "a"*

---

## Before the Structured Streaming lab
The next lab reads `velib-stations` with Spark. It must hold **exactly** the 114,000 messages of the replay: the
first 5 checks of exercise 1 must be right.
```bash
python check.py 1
```
If not, write the clean replay (it asks first); `check.py 1` then says "filled by catchup.py": that is fine for the
Spark lab.
```bash
python catchup.py 2
```

## Stuck?
1. Read the ✗ line and its hint: it names the TODO or the command. Then open the TODO's Hint 1, then Hint 2, under the exercise.
2. Show the first message that differs from the expected one (here for exercise 2):
   ```bash
   python check.py 2 -v
   ```
3. Still stuck after 5 minutes, or the time is up: start the next exercise from the reference state (here: you are on
   exercise 3 and go on with exercise 4). Your code stays as it is; come back to it later.
   ```bash
   python catchup.py 4
   ```
   A topic the catch-up filled shows "filled by catchup.py, not by your exN script" in `check.py`: run
   `catchup.py N` and your exN script again to earn those checks.
4. `No Kafka broker at 127.0.0.1:9092`: the broker is not running. Start it:
   ```bash
   docker compose up -d
   ```
   If `check_env.py` says the broker `was killed` (out of memory, exit 137): stop your other Docker stacks (in their
   folder, `docker compose down`), then start this broker again with the command above.
5. A restarted consumer reads nothing: its group already read everything (committed offsets). The script offers the
   catch-up, which resets the group.
6. Harmless lines: `Failed to acquire idempotence PID … Coordinator load in progress: retrying` right after the broker
   starts (the client retries), and the KIP-848 information line of the console consumer.
