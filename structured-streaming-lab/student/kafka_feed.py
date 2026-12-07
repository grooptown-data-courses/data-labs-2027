"""GIVEN helpers of the Structured Streaming lab for the Kafka side: you do not need to edit (or read) this file.

Used by fill_topic.py (topic velib-stations), live_producer.py (topic velib-live, Part 0) and check_env.py.
The messages are exactly those of the Kafka lab exercise 1 (same topic names, same key, same 5 JSON fields, same
order), so a topic filled here and a topic filled by the Kafka lab are the same topic.
Broker address: 127.0.0.1:9092 by default (the Kafka lab broker); another one: export BOOTSTRAP=host:port
"""
import sys

if sys.version_info < (3, 11):
    sys.exit(f"This lab needs Python 3.11 or newer, this is Python {sys.version.split()[0]}.\n"
             "Follow LAB.md, Setup step 1: create the venv with a newer Python (e.g. python3.12 -m venv .venv).")

import glob  # noqa: E402
import json  # noqa: E402
import os  # noqa: E402
import time  # noqa: E402
from datetime import datetime  # noqa: E402
from pathlib import Path  # noqa: E402

try:
    from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402
    from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
except ImportError:
    sys.exit("The Kafka client (confluent-kafka) is not installed in this Python.\n"
             "Activate the venv (source .venv/bin/activate) and run: pip install -r requirements.txt (LAB.md, Setup).")

HERE = Path(__file__).resolve().parent
BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
BASE = {"bootstrap.servers": BOOTSTRAP}
DATA = Path(os.environ.get("VELIB_DATA", HERE / "data"))
REPLAY_DIR = DATA / "raw" / "stationfeed" / "station_status"
TOPIC = "velib-stations"           # the replay: 114 000 messages, 1 partition (Parts 0, 1, 3, 4)
LIVE_TOPIC = "velib-live"          # Part 0 only: fed live by live_producer.py
REPLAY_MESSAGES = 114000

# ------------------------------------------------------------------------------------------------ terminal output
_COLOUR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def _c(code, s):
    return f"\033[{code}m{s}\033[0m" if _COLOUR else str(s)


def green(s): return _c("32", s)       # noqa: E704
def red(s): return _c("31", s)         # noqa: E704
def yellow(s): return _c("33", s)      # noqa: E704
def bold(s): return _c("1", s)         # noqa: E704
def dim(s): return _c("2", s)          # noqa: E704


def ask(question):
    """y/N question. LAB_YES=1 (or --yes) answers yes; with no terminal the answer is no."""
    if os.environ.get("LAB_YES") == "1":
        print(f"{question} [y/N] y (LAB_YES=1)")
        return True
    if not sys.stdin.isatty():
        print(f"{question} [y/N] n (no terminal: run it with --yes)")
        return False
    return input(f"{question} [y/N] ").strip().lower() in ("y", "yes", "o", "oui")


# ------------------------------------------------------------------------------------------------ broker
_ADMIN = []


def admin():
    if not _ADMIN:
        _ADMIN.append(AdminClient({**BASE, "log_level": 0}))
    return _ADMIN[0]


def topics():
    """{topic: number of partitions}. Stops with a clear message when no broker answers."""
    try:
        md = admin().list_topics(timeout=5)
    except Exception as err:  # noqa: BLE001
        sys.exit(red(f"No Kafka broker at {BOOTSTRAP}") + f" ({err}).\n"
                 "Not started yet? Start the Kafka lab broker: cd ../../kafka-lab-velib-2027 && docker compose up -d "
                 "(LAB.md, Setup step 4), then run this again.")
    return {t: len(m.partitions) for t, m in md.topics.items() if m.error is None and not t.startswith("__")}


def create_topic(topic, partitions=1):
    """Create a topic (1 partition, replication 1). Waits until the broker lists it."""
    for attempt in range(30):
        fut = admin().create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic]
        try:
            fut.result(timeout=20)
            break
        except Exception as err:  # noqa: BLE001
            text = str(err)
            if "already exists" in text and "marked for deletion" not in text:
                break
            if "marked for deletion" in text or "TOPIC_ALREADY_EXISTS" in text:
                time.sleep(1)                       # a deleted topic takes a moment to disappear
                continue
            raise
    for _ in range(30):
        if topic in topics():
            return
        time.sleep(0.5)


def delete_topic(topic):
    admin().delete_topics([topic])[topic].result(timeout=30)
    for _ in range(60):                             # deletion is asynchronous: wait until it is gone
        if topic not in topics():
            return
        time.sleep(0.5)


def watermarks(topic):
    c = Consumer({**BASE, "group.id": "streaming-lab-probe", "enable.auto.commit": False, "log_level": 0})
    try:
        md = c.list_topics(topic, timeout=10).topics.get(topic)
        if md is None or md.error is not None:
            return None
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in md.partitions}
    finally:
        c.close()


def count(topic):
    w = watermarks(topic)
    return None if w is None else sum(hi - lo for lo, hi in w.values())


def read_topic(topic):
    """Every (key, value) of a topic, partition by partition, in offset order. Read-only: no consumer group commit."""
    w = watermarks(topic) or {}
    todo = {p: hi for p, (lo, hi) in w.items() if hi > lo}
    if not todo:
        return []
    c = Consumer({**BASE, "group.id": "streaming-lab-reader", "enable.auto.commit": False, "log_level": 0})
    c.assign([TopicPartition(topic, p, w[p][0]) for p in todo])
    rows, deadline = {p: [] for p in todo}, time.time() + 120
    try:
        while todo and time.time() < deadline:
            for m in c.consume(5000, 1.0):
                if m.error():
                    continue
                key = m.key().decode("utf-8", "replace") if m.key() is not None else None
                rows[m.partition()].append((key, m.value()))
                if m.offset() + 1 >= todo.get(m.partition(), 0):
                    todo.pop(m.partition(), None)
    finally:
        c.close()
    return [r for p in sorted(rows) for r in rows[p]]


# ------------------------------------------------------------------------------------------------ the replay
def replay_files():
    files = sorted(glob.glob(os.path.join(str(REPLAY_DIR), "**", "station_status_*.json"), recursive=True))
    if not files:
        sys.exit(red(f"No station_status_*.json file under {REPLAY_DIR}.") +
                 " Unzip the dataset first (LAB.md, Setup step 3: python -m zipfile -e velib-lab-data.zip data).")
    return files


def polls():
    """Yield (polled_at, messages) per poll file of the dataset, in time order (the Kafka lab exercise 1 order).
    polled_at = the time in the file name; *_retry.json files repeat a poll on purpose; 2 files are broken: skipped."""
    for name in replay_files():
        stamp = os.path.basename(name)[len("station_status_"):][:15]
        polled_at = datetime.strptime(stamp, "%Y%m%dT%H%M%S").isoformat()
        try:
            with open(name, encoding="utf-8") as f:
                stations = json.load(f)["data"]["stations"]
        except (ValueError, KeyError):
            continue
        msgs = []
        for s in stations:
            sid = str(s["station_id"])
            msg = {"station_id": sid,
                   "num_bikes_available": s["num_bikes_available"],
                   "num_docks_available": s["num_docks_available"],
                   "is_renting": int(s.get("is_renting", 1)),
                   "polled_at": polled_at}
            msgs.append((sid, json.dumps(msg)))
        yield polled_at, msgs


def produce(topic, poll_iter, interval=0.0, every=50):
    """Send the polls to a topic with an idempotent producer. Returns (polls, messages, delivered, failed)."""
    producer = Producer({**BASE, "enable.idempotence": True})
    state = {"ok": 0, "ko": 0}

    def on_delivery(err, _msg):
        state["ko" if err is not None else "ok"] += 1

    n_polls = n_msgs = 0
    try:
        for polled_at, msgs in poll_iter:
            if n_polls and interval:
                time.sleep(interval)
            for key, value in msgs:
                while True:
                    try:
                        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                        break
                    except BufferError:                 # local queue full: let the broker catch up, then retry
                        producer.poll(1)
                producer.poll(0)
                n_msgs += 1
            n_polls += 1
            if every and n_polls % every == 0:
                print(dim(f"  poll {n_polls:>4}  polled_at {polled_at}  {n_msgs:>8,} messages sent"), flush=True)
    finally:
        producer.flush(60)
    return n_polls, n_msgs, state["ok"], state["ko"]


def replay_messages():
    """The 114 000 (key, value) pairs of the replay, in order."""
    return [m for _, msgs in polls() for m in msgs]


def topic_state(topic=TOPIC):
    """(state, detail) of topic velib-stations: 'missing', 'empty', 'replay' (exactly the replay, once),
    'replay_x<N>' (the replay N times, harmless), 'other' (anything else: own messages, live polls, a typed word...)."""
    parts = topics().get(topic)
    if parts is None:
        return "missing", "the topic does not exist"
    n = count(topic)
    if parts != 1:
        return "other", f"{parts} partitions, {n:,} messages (the lab needs 1 partition: one ordered log)"
    if n == 0:
        return "empty", f"{parts} partition(s), 0 messages"
    want = replay_messages()
    got = read_topic(topic)
    if parts == 1 and got == [(k, v.encode("utf-8")) for k, v in want]:
        return "replay", f"{n:,} messages = the replay"
    k, rest = divmod(len(got), len(want))
    if parts == 1 and k > 1 and not rest and got == [(kk, v.encode("utf-8")) for kk, v in want] * k:
        return f"replay_x{k}", f"{n:,} messages = the replay sent {k} times"
    wanted = {(kk, v.encode("utf-8")) for kk, v in want}
    foreign = sum(1 for r in got if r not in wanted)
    return "other", (f"{parts} partition(s), {n:,} messages, of which {foreign:,} "
                     f"{'is not a poll' if foreign == 1 else 'are not polls'} of the replay"
                     if foreign else f"{parts} partition(s), {n:,} messages: the replay in another order or incomplete")
