"""Given helpers of the Kafka lab. You do not need to change (or read) this file to do the exercises.

What is in here: the Python version guard, the broker address, the dataset paths, the replay reader of exercise 1,
the station names and capacities, small topic helpers used by check.py / catchup.py, the catch-up offer of each
exercise, and the colours of the terminal output.
Broker address: 127.0.0.1:9092 by default; another one: export BOOTSTRAP=host:port
"""
import sys

if sys.version_info < (3, 10):
    sys.exit(f"This lab needs Python 3.10 or newer, this is Python {sys.version.split()[0]}.\n"
             "Follow Setup step 1 of README.md: create the venv with a newer Python (e.g. python3.12 -m venv .venv).")

import base64  # noqa: E402
import glob  # noqa: E402
import gzip  # noqa: E402
import json  # noqa: E402
import os  # noqa: E402
import time  # noqa: E402
import urllib.request  # noqa: E402
from datetime import datetime, timezone  # noqa: E402
from pathlib import Path  # noqa: E402

try:
    from confluent_kafka import Consumer, Producer, TopicCollection, TopicPartition  # noqa: E402,F401
    from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
except ImportError:
    sys.exit("The Kafka client is not installed in this Python.\n"
             "Activate the venv (source .venv/bin/activate) and run: pip install -r requirements.txt (Setup step 2).")

HERE = Path(__file__).resolve().parent
BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
CONTAINER = os.environ.get("KAFKA_CONTAINER", "kafka")      # the container name of docker-compose.yml
BASE = {"bootstrap.servers": BOOTSTRAP}                     # start every client config from this
DATA = Path(os.environ.get("VELIB_DATA", HERE / "data"))
REPLAY_DIR = DATA / "raw" / "stationfeed" / "station_status"
INFO_FILE = DATA / "raw" / "stationfeed" / "station_information" / "20261116" / "station_information.json"
LIVE_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"
LAB_DATA = HERE / "lab_data"

# topic -> partitions. velib-stations keeps 1 partition: the Structured Streaming lab reads it next.
TOPICS = {"velib-stations": 1, "station-activity": 3, "empty-stations": 1}
EX5_TOPICS = {"velib-mixed": 1, "velib-clean": 1, "velib-dlq": 1}
GROUPS = {2: "station-activity", 3: "empty-stations", 4: "alerts", 5: "validator", 6: "archive", 7: "activity-board"}
ALERTS_FILE = HERE / "alerts.txt"
ARCHIVE_FILE = HERE / "archive" / "velib-stations.jsonl"
OUT_DIR = HERE / "out"
CATCHUP_MARK = HERE / ".catchup.json"   # topics that hold messages written by catchup.py (not by your scripts)

# ---------------------------------------------------------------------------------------------- terminal output
_COLOUR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def _c(code, s):
    return f"\033[{code}m{s}\033[0m" if _COLOUR else str(s)


def green(s): return _c("32", s)       # noqa: E704
def red(s): return _c("31", s)         # noqa: E704
def yellow(s): return _c("33", s)      # noqa: E704
def bold(s): return _c("1", s)         # noqa: E704
def dim(s): return _c("2", s)          # noqa: E704


OK, KO, SKIP = green("✓"), red("✗"), yellow("–")


def bar(pct, width=24):
    full = int(width * pct / 100)          # floor: the bar is full only at 100% right
    return green("█" * full) + dim("░" * (width - full))


def banner(n, title, flow):
    print(bold(f"Exercise {n}: {title}") + dim(f"   {flow}"), flush=True)


# ---------------------------------------------------------------------------------------------- broker
_ADMIN = []


def admin():
    """One AdminClient for the whole script. (A throw-away client can be garbage-collected before the broker answers,
    and its request then never completes.) log_level 0: no "Connection refused" flood when the broker is down."""
    if not _ADMIN:
        _ADMIN.append(AdminClient({**BASE, "log_level": 0}))
    return _ADMIN[0]


def connect(topics=()):
    """Stop with a clear message if the broker is down or a topic is missing. Returns the cluster metadata.
    (Without this check a consumer whose broker is down just waits, in silence.)"""
    try:
        md = admin().list_topics(timeout=5)
    except Exception as err:  # noqa: BLE001
        sys.exit(red(f"No Kafka broker at {BOOTSTRAP}") + f" ({err}).\n"
                 "Not started yet? Setup step 3: docker compose up -d   (then: docker ps)")
    missing = [t for t in topics if t not in md.topics]
    if missing:
        sys.exit(red(f"Topic(s) missing: {', '.join(missing)}.") + " Exercise 0 creates them "
                 "(or: python catchup.py 1).")
    return md


def partitions(topic, md=None):
    md = md or admin().list_topics(timeout=10)
    t = md.topics.get(topic)
    return None if t is None or t.error is not None else len(t.partitions)


def watermarks(topic):
    """{partition: (low, high)} of a topic, or None if it does not exist."""
    c = Consumer({**BASE, "group.id": "lab-probe", "enable.auto.commit": False, "log_level": 0})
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


def read_topic(topic, headers=False):
    """Every message of a topic, read WITHOUT joining a consumer group (assign, no commit): read-only.
    Returns a list of (partition, offset, key, value bytes[, headers])."""
    w = watermarks(topic)
    if not w:
        return []
    c = Consumer({**BASE, "group.id": "lab-reader", "enable.auto.commit": False, "log_level": 0})
    c.assign([TopicPartition(topic, p, lo) for p, (lo, hi) in w.items() if hi > lo])
    todo = {p: hi for p, (lo, hi) in w.items() if hi > lo}
    out, deadline = [], time.time() + 120
    try:
        while todo and time.time() < deadline:
            for m in c.consume(5000, 1.0):
                if m.error():
                    continue
                key = m.key().decode("utf-8", "replace") if m.key() is not None else None
                row = (m.partition(), m.offset(), key, m.value())
                out.append(row + ((dict((k, (v or b"").decode("utf-8", "replace")) for k, v in (m.headers() or [])),)
                                  if headers else ()))
                if m.offset() + 1 >= todo.get(m.partition(), 0):
                    todo.pop(m.partition(), None)
    finally:
        c.close()
    return out


def committed(group, topic):
    """{partition: committed offset} of a consumer group on a topic ({} if the group never committed)."""
    from confluent_kafka import ConsumerGroupTopicPartitions
    w = watermarks(topic) or {}
    try:
        f = admin().list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group, [TopicPartition(topic, p) for p in w])], request_timeout=10)[group]
        return {tp.partition: tp.offset for tp in f.result(timeout=20).topic_partitions if tp.offset >= 0}
    except Exception:  # noqa: BLE001
        return {}


def lag(group, topic):
    """Messages the group has not committed yet (None if it never committed on this topic)."""
    w, c = watermarks(topic), committed(group, topic)
    if not w or not c:
        return None
    return sum(hi - c.get(p, lo) for p, (lo, hi) in w.items())


# ---------------------------------------------------------------------------------------------- dataset
def read_polls(source, interval=0.0, polls=0):
    """Yield (polled_at, stations) once per poll of the feed. `stations` is the GBFS list of
    {"station_id", "num_bikes_available", "num_docks_available", "is_renting", ...}.

    source = a FOLDER of station_status_<YYYYMMDD>T<HHMMSS>.json files (the replay: one file = one poll, in time order,
             polled_at = the time in the file name; the dataset holds 2 broken files, skipped, and *_retry.json files
             that repeat a poll on purpose: duplicates happen in real feeds),
             a single JSON FILE (one poll), or the live URL (polled_at = now, UTC).
    interval = seconds to wait between two polls. polls = stop after that many polls (0 = all / forever)."""
    if str(source).startswith("http"):
        def gen():
            while True:
                # the Vélib' server answers HTTP 403 to Python's default User-Agent: send a named one
                req = urllib.request.Request(str(source), headers={"User-Agent": "velib-kafka-lab/2027"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    yield datetime.now(timezone.utc).isoformat(timespec="seconds"), json.load(r)["data"]["stations"]
    elif os.path.isdir(source):
        files = sorted(glob.glob(os.path.join(str(source), "**", "station_status_*.json"), recursive=True))
        if not files:
            sys.exit(red(f"No station_status_*.json file under {source}.") + " Unzip the dataset first (Setup step 4).")

        def gen():
            for name in files:
                stamp = os.path.basename(name)[len("station_status_"):][:15]
                polled_at = datetime.strptime(stamp, "%Y%m%dT%H%M%S").isoformat()
                try:
                    with open(name, encoding="utf-8") as f:
                        stations = json.load(f)["data"]["stations"]
                except (ValueError, KeyError):
                    print(yellow(f"  skipped a broken file: {os.path.basename(name)}"), flush=True)
                    continue
                yield polled_at, stations
    elif os.path.isfile(source):
        def gen():
            with open(source, encoding="utf-8") as f:
                yield datetime.now(timezone.utc).isoformat(timespec="seconds"), json.load(f)["data"]["stations"]
    else:
        sys.exit(red(f"{source} not found.") + " Unzip the dataset first (Setup step 4), or give --source.")
    n = 0
    for polled_at, stations in gen():
        if n and interval:
            time.sleep(interval)
        yield polled_at, stations
        n += 1
        if polls and n >= polls:
            return


def station_info():
    """{station_id: {"name": ..., "capacity": ...}} from the station_information file of the dataset."""
    if not INFO_FILE.exists():
        sys.exit(red(f"{INFO_FILE} not found.") + " Unzip the dataset first (Setup step 4).")
    with open(INFO_FILE, encoding="utf-8") as f:
        return {str(s["station_id"]): {"name": s.get("name", "?"), "capacity": s["capacity"]}
                for s in json.load(f)["data"]["stations"]}


def reference(topic):
    """The reference messages of a topic (lab_data/<topic>.jsonl.gz): list of (key, value bytes or None)."""
    rows = []
    with gzip.open(LAB_DATA / f"{topic}.jsonl.gz", "rt", encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if "b64" in r:
                rows.append((r["k"], None if r["b64"] is None else base64.b64decode(r["b64"])))
            else:
                rows.append((r["k"], r["v"].encode("utf-8")))
    return rows


def checkpoints():
    return json.loads((LAB_DATA / "checkpoints.json").read_text(encoding="utf-8"))


def topic_id(topic):
    """The unique id Kafka gives a topic when it is created (a new topic with the same name gets a new id)."""
    try:
        f = admin().describe_topics(TopicCollection([topic]), request_timeout=10)[topic]
        return str(f.result(timeout=20).topic_id)
    except Exception:  # noqa: BLE001
        return None


def _marks():
    try:
        return json.loads(CATCHUP_MARK.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def by_catchup():
    """Topics whose messages were written by catchup.py (so check.py does not count them as your work).
    A topic counts only if it is still the same topic (same id): a deleted and re-created topic is yours again."""
    return {t for t, tid in _marks().items() if isinstance(tid, str) and tid == topic_id(t)}


def mark_catchup(topic, loaded):
    m = _marks()
    if not isinstance(m, dict):
        m = {}
    if loaded:
        m[topic] = topic_id(topic)
    else:
        m.pop(topic, None)
    CATCHUP_MARK.write_text(json.dumps(m, indent=1), encoding="utf-8")


# ---------------------------------------------------------------------------------------------- while a consumer runs
class Progress:
    """Prints a status line every `every` messages and once when the consumer has read everything (caught up)."""

    def __init__(self, consumer, what="read", every=10000):
        self.c, self.what, self.every, self.n, self.extra, self.shown = consumer, what, every, 0, "", True
        self.t0, self.warned = time.time(), False

    def seen(self, extra=""):
        self.n += 1
        self.extra, self.shown = extra, False
        if self.n % self.every == 0:
            print(dim(f"  {self.n:>7,} {self.what}{'  ' + extra if extra else ''}"), flush=True)

    def idle(self):
        """Call it when poll() returned nothing: says once that the consumer is caught up."""
        if self.n == 0 and not self.warned and time.time() - self.t0 > 15:
            self.warned = True
            try:
                parts = self.c.assignment()
                fresh = parts and all(tp.offset < 0 for tp in self.c.committed(parts, timeout=5))
            except Exception:  # noqa: BLE001
                parts, fresh = None, False
            if not parts:
                print(dim("  no partition yet: the group is still sharing them out (after a crash or a kill, up to "
                          "45 s: the broker waits for the dead member, Q6.3)"), flush=True)
                self.warned = False
                self.t0 = time.time() + 30          # say it again only if it lasts much longer
            elif fresh:
                print(yellow("  nothing read after 15 s: this group has no saved position yet, so auto.offset.reset says\n"
                             "  where to start (default 'latest' = only NEW messages). Ctrl+C, see the TODO on "
                             "auto.offset.reset."), flush=True)
        if self.shown:
            return
        try:
            for tp in self.c.assignment():
                lo, hi = self.c.get_watermark_offsets(tp, timeout=5)
                if hi <= lo:
                    continue                        # empty partition
                pos = self.c.position([tp])[0].offset
                if pos < 0:                         # nothing fetched yet on it: where does the group stand?
                    pos = self.c.committed([tp], timeout=5)[0].offset
                if pos < hi:
                    return
        except Exception:  # noqa: BLE001
            return
        self.shown = self.warned = True
        print(green(f"  ✓ caught up: {self.n:,} {self.what}{'  ' + self.extra if self.extra else ''}")
              + dim("   (waiting for new messages: Ctrl+C to stop)"), flush=True)


# ---------------------------------------------------------------------------------------------- catch-up offer
def require(n):
    """Start of exercise n: check that its input is ready; if not, say what is wrong and offer the catch-up."""
    connect()
    import catchup                                   # noqa: E402  (same folder)
    problems = catchup.problems_before(n)
    if not problems:
        return
    print(yellow(f"Exercise {n} needs what the earlier exercises write, and something is not ready:"))
    for p in problems:
        print(f"  {KO} {p}")
    if ask(f"Run the catch-up now (python catchup.py {n})? It prepares the input of exercise {n}, never your code."):
        catchup.run(n, confirm=False)
        print()
    else:
        print(dim("  Going on without it: your numbers may differ from the expected ones."))


def ask(question):
    if os.environ.get("LAB_YES") == "1":
        print(f"{question} [y/N] y (LAB_YES=1)")
        return True
    if not sys.stdin.isatty():
        print(f"{question} [y/N] n (no terminal: set LAB_YES=1 to answer yes)")
        return False
    return input(f"{question} [y/N] ").strip().lower() in ("y", "yes", "o", "oui")
