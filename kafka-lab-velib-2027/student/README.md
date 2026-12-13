# Kafka lab: the Vélib' stations as a stream

**You build a small real-time pipeline on Apache Kafka 4.4**: the 200 bike stations of the Day-1 dataset are polled
every 5 minutes for 2 days (570 polls). Python only (`confluent-kafka`), one Kafka broker in Docker.

**Duration:** about 2 h 15 for the 9 exercises · **core path:** exercises 0 to 3 (about 1 h) · **alone or in pairs** ·
**not graded**: `check.py` tells you when each exercise is right.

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

## How this lab works (4 commands)
Everything happens in this `student/` folder, in a terminal with the venv active.

| Command | What it does |
|---|---|
| `python check_env.py` | setup check: prints **READY** when you can start |
| `python exN_….py` | the exercise. Each file runs as it is; your part is the lines marked `# TODO N.k` |
| `python check.py N` | checks exercise N on the broker: ✓ / ✗ with a hint, then `Exercise N: x / y checks right · w wrong, u not reached` and, on a new line, `Exercise N: z% right · ✓ done, go to exercise N+1` or `… ✗ not done yet: …` (z counts right checks only). `python check.py` = the whole lab with a progress bar |
| `python catchup.py N` | stuck or behind? puts the broker in the state where exercise N starts (asks first, never touches your code) |

Each exercise script also checks its input when it starts and offers the catch-up if something is missing.
Consumers run until you press **Ctrl+C**; they print `✓ caught up` when they have read everything.
Answers to the questions: `ANSWERS.md` (one folded answer per question: open it after you tried).
**Answer format of the written questions** (not machine-checked): write your answer in your notes, in one to three sentences of your own; when a question asks *how many*, *how long* or *which*, give the number with its unit (e.g. `12 files`, `≈ 30 s`) or the exact name as the tool prints it; then compare with `ANSWERS.md`.

---

## Setup (15 min, at home before the session)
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
**3. The broker** (Compose finds `docker-compose.yml` in the folder above):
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
  memory with the broker. `check_env.py` lists them with their memory and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them; `--yes` stops them without asking.
- `container name "/kafka" is already in use` or `port is already allocated`: another Kafka runs on this laptop.
  `docker ps -a` shows it; stop it (`docker stop <name>`) or remove an old one you no longer need (`docker rm -f kafka`;
  this is also the fix if you started the broker before a `git pull` of this lab).
- Each new terminal: `cd` into `student/` and `source .venv/bin/activate` again.
- At the end of the day: `docker compose down` (keeps the topics) · start again from zero: `docker compose down -v`.

---

## How each exercise reads
Every exercise has the same four blocks, in this order:
**Goal** (one sentence: what we want and why) · **New words** (defined before you meet them, with the syntax you need) ·
**Do** (step by step: the TODOs to fill and the commands to run) · **You should see** (the numbers and lines that tell
you it worked, *before* you run the checker). Then **Check** (`python check.py N`) and the **Questions**.

## Exercise 0: topics from the command line (10 min)
**Goal.** Create the four topics of the lab yourself and send your first messages by hand, so that you see what a
topic, a partition and an offset are before any Python.

**New words.**
- **Topic:** a named log of messages. **Partition:** one ordered, append-only file of a topic; a topic has 1 or more.
- **Offset:** the position of a message in its partition (0, 1, 2…); it never changes once written.
- **Broker:** the Kafka server that stores the partitions (here one broker, in the container `kafka`).
- **Replication factor:** how many brokers keep a copy of each partition (1 here: one broker, one copy).
- **Leader / replicas / ISR:** the broker that serves a partition / the brokers that hold a copy / the copies that are up to date (in-sync replicas).
- Kafka ships CLI tools in the container: `docker exec kafka /opt/kafka/bin/<tool>.sh --bootstrap-server localhost:9092 …`
  (inside the container the broker is `localhost:9092`).
- This broker does **not** create topics automatically: you choose the partitions and the replication factor.

**Do.**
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

**You should see.**
- Step 1: `Created topic velib-stations.` and the same line for the three others.
- Step 2: the four names (`empty-stations`, `hello`, `station-activity`, `velib-stations`), then `PartitionCount: 3	ReplicationFactor: 1`
  and three lines `Partition: 0` / `1` / `2`, each with `Leader: 1	Replicas: 1	Isr: 1`.
- Step 4: one information line about "KIP-848" (not an error: you use that protocol in exercise 7), the lines you
  typed, then `Processed a total of N messages`. The second run prints **the same messages again**.

**Check:** `python check.py 0` → 5 checks, `Exercise 0: 100% right · ✓ done, go to exercise 1`

**Questions**
- **Q0.1** In the `--describe` output, what are `Leader`, `Replicas` and `Isr`? What does replication factor 1 mean for your data?
- **Q0.2** You read `hello` twice and got the same messages twice. What does that tell you about Kafka, compared with a classic message queue?
- **Q0.3** Why is it a good thing that this broker refuses to create a topic that does not exist?

---

## Exercise 1: ingest, a keyed and idempotent producer (15 min)
**Goal.** Put the Vélib' feed into Kafka: `ex1_ingest.py` sends **one message per station per poll** to
`velib-stations`, keyed by station, so that every later job reads the same ordered stream. The reading of the feed is
given (`lab.read_polls`): by default it replays the 2 days of the dataset, 570 polls of 200 stations, in about a
minute. You write the producer side.

**New words.**
- **Producer:** the client that writes messages: `producer = Producer({"bootstrap.servers": ...})` (the starter builds it from `lab.BASE`).
- **`producer.produce(topic, key=..., value=..., on_delivery=callback)`** sends a message. Key and value are bytes or
  text: send the value as JSON text (`json.dumps(msg)`).
- **Key:** chooses the partition: same key → same partition → the messages of that key stay **in order**.
- **Asynchronous send:** `produce()` puts the message in a buffer and returns at once.
- **Delivery callback:** `callback(err, msg)`, called later with the broker's answer (`err is None` = stored), when you
  call `producer.poll(0)` or `producer.flush()`. **`flush()`** at the end waits for every answer.
- **Idempotent producer:** the setting `"enable.idempotence": True` makes the broker recognise a batch the client
  sends again after a network timeout, so it is written once and in order. It is **off by default** in this client.

**Do.**
1. Open `ex1_ingest.py` and fill **TODO 1.1** (idempotence), **1.2** (the message), **1.3** (send it), **1.4** (count deliveries).
   The message has exactly these 5 fields (exercise 2 and the next Spark lab read them):
   ```json
   {"station_id": "1055541632", "num_bikes_available": 27, "num_docks_available": 14, "is_renting": 1, "polled_at": "2026-11-16T00:00:00"}
   ```
2. Run it: `python ex1_ingest.py`
3. Look inside the topic: how many messages, and a few of them:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic velib-stations
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-stations --from-beginning --max-messages 3 --formatter-property print.key=true
   ```

**You should see.**
- Step 2: a progress line every 50 polls, two `skipped a broken file:` lines (`…20261116T083500.json`, `…20261117T053500.json`), then
  ```text
  570 polls, 114,000 messages sent to velib-stations: 114,000 delivered
  ```
  "sent" and "delivered" must be equal: "delivered" is counted by your callback.
- Step 3: `velib-stations:0:114000` (one partition, end offset 114,000), then 3 messages, each `<station id>` + a tab + the JSON of the 5 fields.

**Check:** `python check.py 1` → 5 checks (count, keys, fields, content, idempotent batches read in the broker's log:
`569 batches, 0 without a producer id`).
Ran it twice? `velib-stations` then holds 228,000 messages: `python catchup.py 1` empties it (it asks), then run again.

Optional, the real thing: `python ex1_ingest.py --live --polls 3` polls the live Vélib' Métropole feed (open data,
about 1,500 stations) every 60 s into another topic, `velib-live` (create it first, like in exercise 0).
Your exercise topics keep the replay.

**Questions**
- **Q1.1** Why is the key the station id? What would go wrong without a key, once a topic has several partitions?
- **Q1.2** What does `enable.idempotence` protect you from, and what does it *not* protect you from? (The replay sends a few polls twice on purpose: the `*_retry.json` files.)
- **Q1.3** `produce()` returned without error. Is the message stored? Why do you need the callback and `flush()`?

---

## Exercise 2: station activity, consume, transform, produce (20 min)
**Goal.** Turn the polls into movements: read `velib-stations` and send an event to `station-activity` each time the
**free docks** of a station change (`delta_docks` > 0 = bikes returned, < 0 = bikes rented), the stream a live
"activity board" would show.

**New words.**
- **Consumer group** (`group.id`): the name under which a consumer reads. Kafka remembers, per group and per
  partition, the **committed offset**: where the group stopped. Restart the script: it resumes there.
- **`auto.offset.reset`:** where a group starts **the first time** (no committed offset yet): `earliest` = the
  oldest message, `latest` (the default) = only new messages.
- **The poll loop:** `m = consumer.poll(1.0)` returns one message or `None`; `m.value()`, `m.key()`, `m.partition()`,
  `m.offset()`. By default the client commits the offsets of what `poll()` returned, every 5 s, in the background.
- **Consume, transform, produce:** a consumer that is also a producer.
- **State:** what the job must remember between messages (here the previous docks of each station), kept in a Python dict.

**Do.**
1. Fill **TODO 2.1** (start from the beginning), **2.2** (compare with the previous poll of the same station),
   **2.3** (send the event, keyed by station).
2. Run `python ex2_station_activity.py`; when it prints `✓ caught up`, press Ctrl+C.

**You should see.**
```text
  +1 docks at station 571923059  (2026-11-16T00:05:00)
  -1 docks at station 570185777  (2026-11-16T00:05:00)
  …
   10,000 polls read  522 events sent
  …
  ✓ caught up: 114,000 polls read  24,485 events sent   (waiting for new messages: Ctrl+C to stop)
```
**24,485** events: far fewer than the 114,000 polls (Q2.3).

**Check:** `python check.py 2` → 6 checks: 24,485 events, identical to the expected ones, each station in one partition (199 stations).
Fixed a bug and want to run again from the start? `python catchup.py 2` empties `station-activity` and resets the group.

**Questions**
- **Q2.1** What do `group.id` and `auto.offset.reset` do? What would this script read with `latest`?
- **Q2.2** Stop the script and start it again later. What happens to the dict `last`, and to the events? How do real stream processors keep such state?
- **Q2.3** 114,000 polls in, 24,485 events out. Why so few?

---

## Exercise 3: empty stations, state per station (15 min)
**Goal.** Warn the operator when a station runs dry: read `velib-stations` and send `BECAME_EMPTY` when a station
reaches 0 bikes and `NO_LONGER_EMPTY` when it has bikes again, to `empty-stations`, with the same rules as the Day-1
PySpark lab, so the **same numbers: 784 / 770**.

**New words.**
- **Usable poll** (the Day-1 rules): a poll of a station that **rents** (`is_renting == 1`) and is **valid** (known
  station, `0 <= bikes <= capacity`, `docks >= 0`). Ignore the others completely (no event, no change of state).
  The capacities are given (`capacity` dict).
- **Transition:** an event is sent only when the state of a station changes (not empty → empty, or back). The first
  usable poll of a station only sets its state.
- **Two groups, one topic:** two consumer groups reading the same topic each receive **every** message: exercise 2 is not disturbed.

**Do.**
1. Fill **TODO 3.1** (the rules) and **TODO 3.2** (the transition, the event, the send).
2. Run `python ex3_empty_stations.py` until `✓ caught up`, then Ctrl+C.

**You should see.**
```text
  BECAME_EMPTY     station 653190196  (2026-11-16T00:30:00)
  BECAME_EMPTY     station 19941915381  (2026-11-16T01:00:00)
  NO_LONGER_EMPTY  station 19941915381  (2026-11-16T01:10:00)
  …
  ✓ caught up: 114,000 polls read  784 became empty, 770 no longer empty   (waiting for new messages: Ctrl+C to stop)
```

**Check:** `python check.py 3` → 4 checks: 784 + 770, identical to the expected events, and they alternate per station.

**Questions**
- **Q3.1** Why read `velib-stations` and not the activity events of exercise 2?
- **Q3.2** The replay contains duplicated polls. What do they do to this exercise?
- **Q3.3** Why 784 and 770, and not twice the same number?

**Core path done.** `python check.py` shows your progress on the whole lab.

---

## Exercise 4: alerts with station names (10 min)
**Goal.** Make the events readable by a person: read `empty-stations` and, for each `BECAME_EMPTY`, print and append
to `alerts.txt` a line with the station's name:
`ALERT 2026-11-16T00:30:00 no bike left at LCL Campus - Place Oscar Niemeyer (station 653190196)`.

**New words.**
- **Lookup join:** joining a stream with a small static table (the station names, loaded once into a dict).
- `auto.offset.reset` again: here you need the events already in the topic.

**Do.** Fill **TODO 4.1** and **4.2**; run `python ex4_alerts.py` until `✓ caught up`; Ctrl+C.

**You should see.**
```text
  ALERT 2026-11-16T00:30:00 no bike left at LCL Campus - Place Oscar Niemeyer (station 653190196)
  ALERT 2026-11-16T01:00:00 no bike left at Gare RER - Canadiens (station 19941915381)
  …
  ✓ caught up: 1,554 events read  784 alerts   (waiting for new messages: Ctrl+C to stop)
```
1,554 events read (784 + 770), **784** alerts, and the same 784 lines in `alerts.txt`.

**Check:** `python check.py 4` → 4 checks: 784 alerts with the right times, names and ids.

**Questions**
- **Q4.1** For a real alert service, would you choose `earliest` or `latest`? Why? What happens once the group has committed?
- **Q4.2** The names are a static file here. What would you do if station names changed while the stream runs?

---

## Exercise 5: validate at the door, dead-letter queue (15 min)
**Goal.** Survive bad input: `velib-mixed` holds station polls with bad messages slipped in; `ex5_validate.py` sends
each message either to `velib-clean` (valid, **unchanged**) or to the dead-letter queue `velib-dlq` (bad, unchanged,
with **why** and **where** in headers), and never crashes.

**New words.**
- **Contract** of a station message: the 5 fields of exercise 1 with their types, both counts >= 0 (no capacity check
  here), `is_renting` 0 or 1, a non-empty `station_id`. In Python `True` is an `int`: refuse booleans explicitly.
- **Dead-letter queue (DLQ):** a topic where a job parks the messages it cannot process, so that it can go on and a person can look at them later.
- **Decoding errors:** `m.value()` is bytes, or `None` for an empty message. Decoding can fail: `UnicodeDecodeError`, `json.JSONDecodeError` (a `ValueError`).
- **Headers:** key/value metadata next to the payload: `producer.produce(topic, key=…, value=…, headers={"error": "...", "source": "..."})`.

**Do.**
1. `python feed_mixed.py` (given): creates `velib-mixed`, `velib-clean`, `velib-dlq` and fills `velib-mixed`.
2. Look at a few raw messages around a bad one:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-mixed --partition 0 --offset 69 --max-messages 3
   ```
3. Fill **TODO 5.1** (the contract), **5.2** (forward), **5.3** (dead letter with headers). Run `python ex5_validate.py` until `✓ caught up`; Ctrl+C.
4. Read the dead letters with their headers:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib-dlq --from-beginning --formatter-property print.headers=true
   ```

**You should see.**
- Step 1: three `✓ topic … created` lines and `✓ velib-mixed: 2,014 messages written`.
- Step 2: a station JSON, then `hello` (offset 70: not JSON), then a station JSON.
- Step 3: one `to DLQ  velib-mixed[0]@70: not JSON` line per bad message, then
  `✓ caught up: 2,014 messages read  1,998 clean, 16 to the DLQ`.
- Step 4:
  ```text
  error:not JSON,source:velib-mixed/0/70	hello
  error:empty message,source:velib-mixed/0/213	null
  error:not a JSON object,source:velib-mixed/0/356	[1, 2, 3]
  …
  ```

**Check:** `python check.py 5` → 6 checks: the 1,998 valid messages in `velib-clean` unchanged, the 16 bad ones in `velib-dlq` with their headers.

**Questions**
- **Q5.1** 14 bad messages were planted. How many reach your DLQ, and where do the others come from?
- **Q5.2** Stop, skip or dead-letter: compare the three choices for a bad message. What does a DLQ need to be useful?
- **Q5.3** Why copy the bad bytes unchanged instead of "fixing" them? Where would such a contract live in a real platform?

---

## Exercise 6: archive, commit after write (15 min)
**Goal.** Archive `velib-stations` into `archive/velib-stations.jsonl` (one line per message, with its partition and
offset) so that a crash can never **lose** a line: save the group's position only after the line is written.

**New words.**
- **Store vs commit:** by default the client marks a message as done (**stores** its offset) as soon as `poll()`
  returns it, and **commits** (sends the stored offsets to Kafka) in the background every 5 s.
- **At most once:** a crash between that commit and your write loses the message.
- `"enable.auto.offset.store": False`: offsets are stored only when you call `consumer.store_offsets(message=m)`.
  `"enable.auto.commit": False`: the stored offsets are sent to Kafka only when you call `consumer.commit()`.
- **At least once:** write, *then* store, *then* commit: a crash can only make you write a line twice.

**Do.**
1. Fill **TODO 6.1** (two settings) and **TODO 6.2** (write, flush, store, commit every 1,000 lines).
2. Crash test: `python ex6_archive.py --crash-after 30000` dies like a `kill -9` after 30,000 lines.
3. Run `python ex6_archive.py` again until `✓ caught up`, then Ctrl+C. It may wait about 45 s before reading: Q6.3.

**You should see.**
- Step 2: `CRASH after 30,000 lines (no commit, no close)`.
- Step 3: maybe `no partition yet: the group is still sharing them out (… up to 45 s …)`, then
  `✓ caught up: 85,000 messages read  85,000 lines written`. It counts only this run, not the whole file: the restart
  begins at the last commit (29,000), so 1,000 lines are written twice and the file holds **115,000** lines.

**Check:** `python check.py 6` → 5 checks: no offset missing, the commit never ahead of the file, and `1,000 offsets archived twice, none lost`.

**Questions**
- **Q6.1** What can go wrong with the default commit settings if the script crashes?
- **Q6.2** After your crash test, which lines are in the file twice, and why? How should a reader of the archive handle them?
- **Q6.3** Why did the restart wait before reading, and why does Ctrl+C not cause that wait?

---

## Exercise 7: scale out a consumer group (15 min)
**Goal.** Share the work: run the same consumer several times in one group on the **3 partitions** of
`station-activity`, and watch Kafka share the partitions between the members, with the new consumer group protocol
of Kafka 4 (**KIP-848**).

**New words.**
- **Member:** one running consumer of a group. In one group, each partition is read by **one** member at a time.
- **Rebalance:** members join or leave, so the partitions move between them.
- **KIP-848** (`"group.protocol": "consumer"`): the broker computes the assignment and moves only the partitions that
  must move; the others keep flowing.
- **Assign / revoke callbacks:** `consumer.subscribe([topic], on_assign=f, on_revoke=g)`: Kafka calls
  `f(consumer, partitions)` when this member gets partitions and `g(…)` when it loses some (lists of `TopicPartition`, see `p.partition`).

**Do.**
1. Fill **TODO 7.1** (the protocol) and **TODO 7.2** (record and print the partitions you get).
2. Terminal 1: `python ex7_scale_out.py A`. A few seconds later, terminal 2: `python ex7_scale_out.py B`.
   (Each terminal: `cd student`, `source .venv/bin/activate`.) Watch the `+` and `-` lines.
3. Add C, then D. What does D get? Stop B: what happens to A?
4. When all are `✓ caught up`, stop them all with Ctrl+C (each writes `out/ex7_<name>.json`).

**You should see.**
```text
  [A] + partitions [0, 1, 2]   now owns [0, 1, 2]     (terminal 1, alone)
  [A] - partitions [2]   now owns [0, 1]             (terminal 1, when B joins)
  [B] + partitions [2]   now owns [2]                (terminal 2)
```
A keeps reading partitions 0 and 1 while B joins (only partition 2 moves). Together the members read the 24,485
events of exercise 2, ending with `✓ caught up` in each terminal (partition 0: 8,717, partition 1: 7,547,
partition 2: 8,221; who read which part depends on when each one joined). With 4 members, one owns nothing.

**Check:** `python check.py 7` → 4 checks: the KIP-848 protocol, lag 0, at least 2 members that shared the 3 partitions.
Again from the start: `python catchup.py 7`.

**Questions**
- **Q7.1** What does `group.protocol=consumer` change compared with the classic rebalance?
- **Q7.2** What does the 4th member get with 3 partitions? What does that tell you about choosing a partition count?
- **Q7.3** Why can each member keep per-station state safely here? What would break it?

---

## Exercise 8: lag monitor (10 min)
**Goal.** Watch the health of the pipeline: `ex8_lag.py` prints, for every consumer group, per partition: committed
offset, end offset, **lag**; this is the first metric ops teams watch on a Kafka platform.

**New words.**
- **High watermark:** the end of a partition (the offset of the next message to be written).
- **Lag:** high watermark − committed offset = how many messages a group has not read yet.
- **AdminClient:** `admin = lab.admin()`: `admin.list_consumer_groups()` and
  `admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])` (futures: call `.result()`).
- `probe.get_watermark_offsets(TopicPartition(topic, p))` returns `(low, high)` (`probe` is a consumer of the starter
  that joins no group: it only asks for offsets).

**Do.** Fill **TODO 8.1–8.3**; run `python ex8_lag.py --once`, then `python ex8_lag.py` (refreshes every 2 s)
while `python catchup.py 2` + `python ex2_station_activity.py` run in another terminal: watch a lag go down to 0.
Same view from the CLI: `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups`

**You should see** (after every exercise, all lags at 0; the `console-consumer-…` groups of exercise 0 may show up too: that is normal):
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

**Check:** `python check.py 8` → 3 checks (it runs your `ex8_lag.py --once` and compares).

**Questions**
- **Q8.1** What does a lag that grows tell you? A lag that stays at 0: is the job finished?
- **Q8.2** Why must a monitor never join the groups it watches nor commit anything?

---

## Before the Structured Streaming lab
The next lab reads `velib-stations` with Spark. It must hold **exactly** the 114,000 messages of the replay:
`python check.py 1` must show 5 / 5. If not, `python catchup.py 2` writes the clean replay (it asks first); `check.py 1`
then says "filled by catchup.py": that is fine for the Spark lab.

## Stuck?
1. Read the ✗ line and its hint: it names the TODO or the command.
2. `python check.py N -v` shows the first message that differs from the expected one.
3. Still stuck after 5 minutes, or the time is up: `python catchup.py N+1` and go on with the next exercise
   (your code stays as it is; come back to it later). A topic the catch-up filled shows "filled by catchup.py, not by
   your exN script" in `check.py`: run `python catchup.py N` and your exN script to earn those checks.
4. `No Kafka broker at 127.0.0.1:9092`: the broker is not running: `docker compose up -d`.
   If `python check_env.py` says the broker `was killed` (out of memory, exit 137): stop your other Docker stacks
   (`docker compose down` in their folder), then `docker compose up -d` again.
5. A restarted consumer reads nothing: its group already read everything (committed offsets). The script offers the
   catch-up, which resets the group.
6. Harmless lines: `Failed to acquire idempotence PID … Coordinator load in progress: retrying` right after the broker
   starts (the client retries), and the KIP-848 information line of the console consumer.
