"""Check your work: what the broker holds after each exercise, compared with the expected result, and your answers
to the questions (my_answers.py, compared with answer_key.json).

    python check.py         every exercise, then the progress bar of the whole lab
    python check.py 2       only exercise 2 (0 to 8)
    python check.py 2 -v    also show the first message that differs from the expected one

Read-only: it reads the topics without joining any consumer group and commits nothing, so it never changes your
results. Exercise 8 runs your ex8_lag.py --once. A ✗ prints Hint 1 (what to look at); Hint 2 and the full answer of
each TODO are folded in ANSWERS.md.
"""
import argparse
import json
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict

import lab
from lab import KO, OK, SKIP, bold, dim, green, red, yellow

VERBOSE = False


class Ex:
    """The checks of one exercise: ok(...) / ko(...) / skip(...), then a summary line."""

    def __init__(self, n, title, expected):
        self.n, self.title, self.passed, self.total, self.expected = n, title, 0, 0, expected
        self.wrong = self.unreached = self.empty = 0
        print(bold(f"Exercise {n}: {title}"))

    def ok(self, text):
        self.passed += 1
        self.total += 1
        print(f"  {OK} {text}")

    def ko(self, text, hint=""):
        self.total += 1
        self.wrong += 1
        print(f"  {KO} {text}")
        if hint:
            print(dim(f"      → {hint}"))

    def check(self, cond, good, bad, hint=""):
        (self.ok(good) if cond else self.ko(bad, hint))
        return cond

    def skip(self, text):
        self.expected -= 1
        print(f"  {SKIP} {dim(text)}")

    def done(self):
        left = self.expected - self.total
        if left > 0:                       # checks that cannot run before the one above is fixed: not done
            self.total += left
            self.unreached += left
            print(dim(f"    ({left} more check{'s' if left > 1 else ''} once this is fixed)"))
        self.questions()
        colour = green if self.passed == self.total else (yellow if self.passed else red)
        print(f"  Exercise {self.n}: " + colour(counts_line(self.passed, self.total, self.wrong, self.unreached,
                                                           self.empty)))
        nxt = f"go to exercise {self.n + 1}" if self.n < 8 else "the lab is complete"
        print("  " + colour(verdict_line(f"Exercise {self.n}", self.passed, self.total, self.wrong,
                                         self.unreached, nxt, self.empty)) + "\n")
        return self

    def questions(self):
        """The questions of this exercise, read in my_answers.py (never remembered: always the file as it is now)."""
        ids = [q for q, (n, _, _) in QUESTIONS.items() if n == self.n]
        if not ids:
            return
        print(dim("  Questions (my_answers.py):"))
        if ANSWERS_ERROR:
            print(red(f"  !! {ANSWERS_ERROR}"))
        for q in ids:
            _, label, hint = QUESTIONS[q]
            given = ANSWERS.get(q)
            self.total += 1
            if given is None or (isinstance(given, str) and not given.strip()):
                self.empty += 1
                print(f"  {SKIP} {q} {label}: " + dim("not answered yet: write it in my_answers.py"))
            elif answer_ok(given, wanted_answer(q)):
                self.passed += 1
                print(f"  {OK} {q} {label}")
            else:
                self.wrong += 1
                print(f"  {KO} {q} {label}: your answer {given!r} is not right")
                print(dim(f"      → Hint 1: {hint}"))


def _n(count, word):
    return f"{count} {word}" + ("" if count == 1 else "s")


def counts_line(right, total, wrong, unreached, empty=0):
    return f"{right} / {total} checks right · {wrong} wrong, {unreached} not reached, {empty} not answered"


def verdict_line(label, right, total, wrong, unreached, next_step, empty=0):
    """Second progress line (lab rule, Thibaut 2026-12-12): % of RIGHT checks only (wrong, not reached and not
    answered are not right); ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    todo = []
    if wrong:
        todo.append(f"fix the {_n(wrong, 'wrong check')} above (hint printed under {'it' if wrong == 1 else 'each'})")
    if unreached:
        todo.append(f"{_n(unreached, 'check')} not reached yet (they run once the ones above are right)")
    if empty:
        todo.append(f"answer the {_n(empty, 'question')} left in my_answers.py")
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(todo)


# ---------------------------------------------------------------------------------------------------- questions
# id -> (exercise, short label, Hint 1 printed under a wrong answer: where to look, never the answer)
QUESTIONS = {
    "Q0.1": (0, "replication factor 1", "README exercise 0: what a replica is; how many copies exist with factor 1?"),
    "Q0.2": (0, "reading twice", "README exercise 0: an offset never changes once written; does reading delete?"),
    "Q0.3": (0, "no automatic topic creation", "what happens when a producer writes to a misspelt topic name?"),
    "Q1.1": (1, "why a key", "README exercise 1: the key chooses the partition; where does Kafka keep the order?"),
    "Q1.2": (1, "what idempotence removes", "README exercise 1: idempotence recognises a batch the CLIENT resends "
                                            "itself; who sends the *_retry.json polls?"),
    "Q1.3": (1, "produce() returned", "README exercise 1: the send is asynchronous; when does the callback run?"),
    "Q2.1": (2, "latest, first run", "README exercise 2: latest = only NEW messages; does ex1 write any after it ends?"),
    "Q2.2": (2, "state after a restart", "where does the dict `last` live: in Kafka or in the process?"),
    "Q2.3": (2, "24,485 out of 114,000", "when does ex2 send an event? Look at a station's polls 5 minutes apart"),
    "Q3.1": (3, "why velib-stations", "ex2 sends an event only when the free DOCKS change; ex3 watches the BIKES"),
    "Q3.2": (3, "duplicated polls", "a duplicate has the same bikes as the poll before it: does the state change?"),
    "Q3.3": (3, "784 and 770", "per station the events alternate; how can a station start or end?"),
    "Q4.1": (4, "earliest or latest", "README exercise 2: auto.offset.reset applies only when the group has no "
                                      "committed offset yet"),
    "Q4.2": (4, "names that change", "make the table itself a stream: which kind of topic keeps the last value per key?"),
    "Q5.1": (5, "how many dead letters", "count the 'to DLQ' lines of ex5_validate.py, or python check.py 5"),
    "Q5.2": (5, "a useful DLQ", "a DLQ nobody looks at = skip with extra steps"),
    "Q5.3": (5, "keep the bytes", "can you 'fix' bytes that are not UTF-8 without guessing?"),
    "Q6.1": (6, "default commit and a crash", "README exercise 6: when is the offset stored and committed by default?"),
    "Q6.2": (6, "offsets archived twice", "python check.py 6 prints it in the 'crash test done' line"),
    "Q6.3": (6, "the 45-s wait", "a crashed process never calls consumer.close(): what does the broker believe?"),
    "Q7.1": (7, "KIP-848", "README exercise 7: who computes the assignment, and what keeps flowing when B joins?"),
    "Q7.2": (7, "the 4th member", "in one group, how many members can read one partition at a time?"),
    "Q7.3": (7, "key and partition", "the partition = hash(key) modulo the NUMBER of partitions"),
    "Q8.1": (8, "lag at 0", "does a stream ever end? What does the next poll of the feed do?"),
    "Q8.2": (8, "a monitor joins no group", "what does a new member trigger? what does a commit move?"),
}


def load_answers():
    path = lab.HERE / "my_answers.py"
    if not path.exists():
        return {}, "my_answers.py is missing (it comes with the lab: get it again from the kit)"
    try:
        # compiled from the source every run: an edit is never hidden by stale bytecode
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {})), None
    except Exception as exc:  # noqa: BLE001  (a typo in the file must not hide the other checks)
        return {}, f"my_answers.py cannot be read ({type(exc).__name__}: {exc}): fix the line it names"


ANSWERS, ANSWERS_ERROR = load_answers()
try:
    KEY = json.loads((lab.HERE / "answer_key.json").read_text(encoding="utf-8"))["answers"]
except (OSError, ValueError, KeyError):
    KEY = {}


def wanted_answer(q):
    """The accepted answers of q. Q6.2 also accepts the count of YOUR archive (a second crash test changes it)."""
    w = KEY.get(q)
    if q == "Q6.2":
        twice = archived_twice()
        return [w] + ([twice] if twice else [])
    return w


def norm(x):
    return str(x).strip().strip("`'\"").strip().strip("().").strip().lower()


def answer_ok(given, wanted):
    if wanted is None:
        return False
    for w in (wanted if isinstance(wanted, list) else [wanted]):
        if isinstance(w, (int, float)) and not isinstance(w, bool):
            if isinstance(given, bool):
                continue
            try:
                if abs(float(str(given).replace(",", "").replace(" ", "")) - w) < 1e-9:
                    return True
            except (TypeError, ValueError):
                pass
        elif norm(given) == norm(w):
            return True
    return False


def archived_twice():
    """Number of offsets present more than once in archive/velib-stations.jsonl (0 if no file)."""
    f = lab.ARCHIVE_FILE
    if not f.exists():
        return 0
    offs = Counter()
    for ln in f.read_text(encoding="utf-8").splitlines():
        r = fields(ln)
        if r is not None and isinstance(r.get("offset"), int):
            offs[r["offset"]] += 1
    return sum(1 for v in offs.values() if v > 1)


def fields(raw):
    """Parsed JSON object of a message value, or None."""
    try:
        v = json.loads(raw)
        return v if isinstance(v, dict) else None
    except (TypeError, ValueError):
        return None


def canon(key, raw, names):
    """What must be identical between a message and the reference: the key + the named fields."""
    v = fields(raw) or {}
    return (key,) + tuple(json.dumps(v.get(f)) for f in names)


def compare(got, ref, names):
    """Same multiset of messages (key + fields)? Returns (equal, first differing message or None)."""
    g = Counter(canon(k, v, names) for _, _, k, v in got)
    r = Counter(canon(k, v, names) for k, v in ref)
    if g == r:
        return True, None
    extra = g - r
    missing = r - g
    return False, (next(iter(extra), None), next(iter(missing), None))


def show_diff(diff, names):
    if VERBOSE and diff:
        extra, missing = diff
        if extra:
            print(dim(f"      yours, not expected: key={extra[0]} " +
                      ", ".join(f"{n}={x}" for n, x in zip(names, extra[1:]))))
        if missing:
            print(dim(f"      expected, not found: key={missing[0]} " +
                      ", ".join(f"{n}={x}" for n, x in zip(names, missing[1:]))))
    elif diff:
        print(dim("      (python check.py N -v shows the first difference)"))


def group_caught_up(ex, group, topic, script):
    lag = lab.lag(group, topic)
    if lag is None:
        ex.ko(f"consumer group {group} has not committed anything on {topic} yet",
              f"run python {script} until it prints 'caught up' (the group commits every 5 s)")
    elif lag:
        ex.ko(f"consumer group {group} still has {lag:,} message(s) of {topic} to read",
              f"let python {script} run until it prints 'caught up'")
    else:
        ex.ok(f"consumer group {group} has read all of {topic} (lag 0)")
    return lag == 0


STATION = ["station_id", "num_bikes_available", "num_docks_available", "is_renting", "polled_at"]
TYPES = {"station_id": str, "num_bikes_available": int, "num_docks_available": int, "is_renting": int, "polled_at": str}


# ---------------------------------------------------------------------------------------------------------- exercises
def ex0(cp):
    ex = Ex(0, "topics from the command line", 5)
    md = lab.admin().list_topics(timeout=10)
    for t, parts in {**lab.TOPICS, "hello": None}.items():
        have = lab.partitions(t, md)
        if have is None:
            ex.ko(f"topic {t} does not exist", "create it with kafka-topics.sh --create (README, exercise 0)")
        elif parts is not None and have != parts:
            ex.ko(f"topic {t} has {have} partition(s), {parts} expected",
                  f"delete it (kafka-topics.sh --delete --topic {t}) and create it again with --partitions {parts}")
        else:
            ex.ok(f"topic {t} exists" + (f" ({have} partition{'s' if have > 1 else ''})" if parts else ""))
    n = lab.count("hello")
    ex.check(bool(n), f"topic hello holds {n} message(s) typed in the console producer",
             "topic hello is empty", "type a few lines in kafka-console-producer.sh (README, exercise 0 step 3)")
    return ex.done()


def idempotent_batches(topic):
    """(True|False, detail) from the broker's log (kafka-dump-log.sh), or (None, reason) if it cannot be read."""
    cmd = ["docker", "exec", lab.CONTAINER, "sh", "-c",
           f"/opt/kafka/bin/kafka-dump-log.sh --files /var/lib/kafka/data/{topic}-0/00000000000000000000.log"]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as e:
        return None, f"cannot run docker ({type(e).__name__})"
    ids = re.findall(r"producerId: (-?\d+)", r.stdout)
    if r.returncode or not ids:
        return None, f"cannot read the log of {topic} in container {lab.CONTAINER}"
    bad = sum(1 for i in ids if int(i) < 0)
    return bad == 0, f"{len(ids)} batches, {bad} without a producer id"


def written_by_catchup(ex, topic, n):
    """True (and one ✗) when the topic holds the messages catchup.py wrote, not the student's exercise n."""
    if topic not in lab.by_catchup():
        return False
    ex.ko(f"{topic} was filled by catchup.py, not by your ex{n} script",
          f"python catchup.py {n} (empties it, asks first), then run your ex{n} script")
    return True


def ex1(cp):
    ex = Ex(1, "ingest", 5)
    want = cp["velib-stations"]["messages"]
    n = lab.count("velib-stations")
    if n is None:
        ex.ko("topic velib-stations does not exist", "exercise 0")
        return ex.done()
    if written_by_catchup(ex, "velib-stations", 1):
        return ex.done()
    ex.check(n == want, f"velib-stations holds {n:,} messages", f"velib-stations holds {n:,} messages, {want:,} expected",
             "empty: fill TODO 1.1-1.4 and run python ex1_ingest.py (Hint 1 + Hint 2 of each TODO: ANSWERS.md)" if n == 0 else
             ("more than expected: you ran it twice, or --live into velib-stations. "
              "python catchup.py 1 empties it (asks first), then run ex1 again") if n > want else
             "fewer than expected: did ex1_ingest.py finish? (it prints 'delivered')")
    if n == 0:
        return ex.done()
    got = lab.read_topic("velib-stations")
    keys_ok = all(k is not None and (fields(v) or {}).get("station_id") == k for _, _, k, v in got) and got
    ex.check(bool(keys_ok), "every message has the station id as key",
             "some messages have no key, or a key that is not their station_id", "Hint 1 (TODO 1.3): which argument of producer.produce() chooses the partition? Hint 2: ANSWERS.md, TODO 1.3")

    def typed(v):
        f = fields(v)
        return f is not None and all(isinstance(f.get(k), t) and not isinstance(f.get(k), bool) for k, t in TYPES.items())
    bad = sum(1 for *_, v in got if not typed(v))
    ex.check(got and bad == 0, "every value is JSON with the 5 fields and their types",
             f"{bad:,} value(s) without the 5 fields / types" if got else "no message to read",
             "Hint 1 (TODO 1.2): a dict of exactly 5 fields: station_id (text), num_bikes_available, num_docks_available, "
             "is_renting (int), polled_at (text); value = json.dumps(msg). Hint 2: ANSWERS.md, TODO 1.2")
    same, diff = compare(got, lab.reference("velib-stations"), STATION)
    ex.check(same, "content identical to the replay (570 polls x 200 stations)",
             "content differs from the replay", "check polled_at and is_renting; -v shows a difference")
    if not same:
        show_diff(diff, STATION)
    if n:
        idem, detail = idempotent_batches("velib-stations")
        if idem is None:
            ex.skip(f"idempotent producer: not checked ({detail})")
        else:
            ex.check(idem, f"idempotent producer ({detail})", f"producer not idempotent ({detail})",
                     "Hint 1 (TODO 1.1): one producer setting whose name starts with enable. (README exercise 1, last paragraph); "
                     "then python catchup.py 1 and run ex1 again. Hint 2: ANSWERS.md, TODO 1.1")
    return ex.done()


def ex2(cp):
    ex = Ex(2, "station activity", 6)
    want = cp["station-activity"]["messages"]
    if lab.partitions("station-activity") != 3:
        ex.ko("topic station-activity with 3 partitions", "exercise 0 (or python catchup.py 2)")
        return ex.done()
    ex.ok("topic station-activity has 3 partitions")
    if written_by_catchup(ex, "station-activity", 2):
        return ex.done()
    group_caught_up(ex, "station-activity", "velib-stations", "ex2_station_activity.py")
    n = lab.count("station-activity")
    ex.check(n == want, f"station-activity holds {n:,} events", f"station-activity holds {n:,} events, {want:,} expected",
             "0: Hint 1 (TODO 2.1): with the default auto.offset.reset a new group reads only NEW messages; "
             "TODO 2.2-2.3 send the events (ANSWERS.md: Hint 2 of each TODO)" if n == 0 else
             "more: the script ran twice over the replay (python catchup.py 2 starts it clean)" if n > want else
             "fewer: is it caught up? is velib-stations the clean replay (python check.py 1)?")
    if not n:
        return ex.done()
    got = lab.read_topic("station-activity")
    names = STATION + ["delta_docks"]
    deltas_ok = got and all(isinstance((fields(v) or {}).get("delta_docks"), int) and fields(v)["delta_docks"] != 0
                            and (fields(v) or {}).get("station_id") == k for _, _, k, v in got)
    ex.check(bool(deltas_ok), "every event: key = station id, delta_docks = a non-zero integer",
             "some events have no key, or no / a zero delta_docks",
             "Hint 1 (TODO 2.2-2.3): an event only when the station was seen before AND its docks changed; "
             "key = the station id. Hint 2: ANSWERS.md, TODO 2.2")
    same, diff = compare(got, lab.reference("station-activity"), names)
    ex.check(same, "events identical to the expected ones", "events differ from the expected ones",
             "first poll of a station = no event; delta = new docks - previous docks")
    if not same:
        show_diff(diff, names)
    parts = defaultdict(set)
    for p, _, k, _ in got:
        parts[k].add(p)
    split = sum(1 for s in parts.values() if len(s) > 1)
    ex.check(got and split == 0, f"each station stays in one partition ({len(parts)} stations)",
             f"{split} station(s) spread over several partitions" if got else "no event to look at",
             "produce with key=station_id")
    return ex.done()


def ex3(cp):
    ex = Ex(3, "empty stations", 4)
    c = cp["empty-stations"]
    if lab.partitions("empty-stations") is None:
        ex.ko("topic empty-stations exists", "exercise 0 (or python catchup.py 3)")
        return ex.done()
    if written_by_catchup(ex, "empty-stations", 3):
        return ex.done()
    group_caught_up(ex, "empty-stations", "velib-stations", "ex3_empty_stations.py")
    got = lab.read_topic("empty-stations")
    ev = Counter((fields(v) or {}).get("event") for *_, v in got)
    ok = ev["BECAME_EMPTY"] == c["BECAME_EMPTY"] and ev["NO_LONGER_EMPTY"] == c["NO_LONGER_EMPTY"] and len(got) == c["messages"]
    ex.check(ok, f"{ev['BECAME_EMPTY']} BECAME_EMPTY + {ev['NO_LONGER_EMPTY']} NO_LONGER_EMPTY (same as the Day-1 lab)",
             f"{ev['BECAME_EMPTY']} BECAME_EMPTY + {ev['NO_LONGER_EMPTY']} NO_LONGER_EMPTY"
             f" ({len(got)} messages), {c['BECAME_EMPTY']} + {c['NO_LONGER_EMPTY']} expected",
             "0: Hint 1 (TODO 3.2): send an event only when `empty` differs from was_empty[sid] "
             "(Hint 2: ANSWERS.md, TODO 3.2)" if not got else
             "too many: Hint 1 (TODO 3.1): usable() must return False for closed or invalid polls (4 rules in its "
             "docstring); or it ran twice (python catchup.py 3)")
    if not got:
        return ex.done()
    names = STATION + ["event"]
    same, diff = compare(got, lab.reference("empty-stations"), names)
    ex.check(same, "events identical to the expected ones", "events differ from the expected ones",
             "the first usable poll only sets the state; ignored polls do not change it")
    if not same:
        show_diff(diff, names)
    seq = defaultdict(list)
    for p, o, k, v in sorted(got, key=lambda r: (r[0], r[1])):
        seq[k].append((fields(v) or {}).get("event"))
    twice = sum(1 for s in seq.values() for a, b in zip(s, s[1:]) if a == b)
    ex.check(got and twice == 0, "per station, events alternate (never twice the same in a row)",
             f"{twice} repeated event(s) in a row" if got else "no event to look at",
             "send an event only when the state CHANGES (TODO 3.2)")
    return ex.done()


def ex4(cp):
    ex = Ex(4, "alerts", 4)
    if lab.count("empty-stations") != cp["empty-stations"]["messages"]:
        ex.ko("input empty-stations is complete", "finish exercise 3, or python catchup.py 4")
    else:
        ex.ok("input empty-stations is complete")
    group_caught_up(ex, "alerts", "empty-stations", "ex4_alerts.py")
    if not lab.ALERTS_FILE.exists():
        ex.ko("alerts.txt exists", "run python ex4_alerts.py (Hint 1 + Hint 2 of TODO 4.1-4.2: ANSWERS.md)")
        return ex.done()
    lines = [ln for ln in lab.ALERTS_FILE.read_text(encoding="utf-8").splitlines() if ln.strip()]
    want = cp["alerts"]
    ex.check(len(lines) == want, f"alerts.txt holds {len(lines)} alerts", f"alerts.txt holds {len(lines)} alerts, {want} expected",
             "Hint 1 (TODO 4.2): only BECAME_EMPTY events; ran twice? python catchup.py 4 renames alerts.txt and "
             "resets the group")
    names = {sid: s["name"] for sid, s in lab.station_info().items()}
    expected = Counter(f"ALERT {fields(v)['polled_at']} no bike left at {names.get(k, 'unknown station')} (station {k})"
                       for k, v in lab.reference("empty-stations") if fields(v)["event"] == "BECAME_EMPTY")
    diff = Counter(lines) - expected
    ex.check(lines and not diff and Counter(lines) == expected, "every alert has the right time, station name and id",
             f"{sum(diff.values())} line(s) differ from the expected format/content" if lines else "no alert",
             "format: ALERT <polled_at> no bike left at <name> (station <id>)")
    if diff and VERBOSE:
        print(dim(f"      first unexpected line: {next(iter(diff))}"))
    return ex.done()


def ex5(cp):
    ex = Ex(5, "validate at the door", 6)
    c = cp["velib-mixed"]
    n = lab.count("velib-mixed")
    if n != c["messages"]:
        ex.ko("input velib-mixed is ready", "run python feed_mixed.py first")
        return ex.done()
    ex.ok(f"input velib-mixed holds {n:,} messages")
    if lab.count("velib-clean") is None or lab.count("velib-dlq") is None:
        ex.ko("topics velib-clean and velib-dlq exist", "python feed_mixed.py creates them")
        return ex.done()
    group_caught_up(ex, "validator", "velib-mixed", "ex5_validate.py")
    ref = lab.reference("velib-mixed")
    bad_offsets = set(c["invalid_offsets"])
    clean_ref = [(k, v) for i, (k, v) in enumerate(ref) if i not in bad_offsets]
    clean = lab.read_topic("velib-clean")
    ex.check(Counter((k, v) for *_, k, v in clean) == Counter(clean_ref),
             f"velib-clean holds the {c['valid']:,} valid messages, unchanged (same key, same bytes)",
             f"velib-clean holds {len(clean):,} messages, {c['valid']:,} valid ones expected (unchanged)",
             "Hint 1 (TODO 5.1-5.2): every rule of the contract_error() docstring, and forward the message as it came "
             "(same key, same bytes). Hint 2: ANSWERS.md, TODO 5.1")
    dlq = lab.read_topic("velib-dlq", headers=True)
    ex.check(len(dlq) == c["invalid"], f"velib-dlq holds {len(dlq)} dead letters",
             f"velib-dlq holds {len(dlq)} messages, {c['invalid']} expected",
             "Hint 1 (TODO 5.1, 5.3): every message that breaks the contract goes there, unchanged; "
             "ran twice? python catchup.py 5. Hint 2: ANSWERS.md, TODO 5.3")
    if not dlq:
        return ex.done()
    ex.check(dlq and all(h.get("error") and h.get("source") for *_, h in dlq),
             "every dead letter has the headers error and source",
             "some dead letters lack the error / source header" if dlq else "no dead letter",
             "Hint 1 (TODO 5.3): produce(..., headers={...}) with two keys, error and source. Hint 2: ANSWERS.md, TODO 5.3")
    srcs = {h.get("source", "") for *_, h in dlq}
    want = {f"velib-mixed/0/{o}" for o in bad_offsets}
    ex.check(srcs == want, "the source headers point at exactly the bad messages of velib-mixed",
             "the source headers do not match the bad messages", "source = topic/partition/offset of the input message")
    return ex.done()


def ex6(cp):
    ex = Ex(6, "archive, commit after write", 5)
    want = cp["velib-stations"]["messages"]
    f = lab.ARCHIVE_FILE
    if not f.exists():
        ex.ko("archive/velib-stations.jsonl exists", "run python ex6_archive.py (Hint 1 + Hint 2 of TODO 6.1-6.2: ANSWERS.md)")
        return ex.done()
    rows, broken = [], 0
    for ln in f.read_text(encoding="utf-8").splitlines():
        r = fields(ln)
        if r is None or not isinstance(r.get("offset"), int):
            broken += 1
        else:
            rows.append(r)
    if not rows and not broken:
        com = lab.committed("archive", "velib-stations").get(0)
        ex.ko("the archive file is empty" + (f" but group archive committed {com:,}: messages read, never written"
                                              if com else ""),
              "Hint 1 (TODO 6.2): write the line BEFORE store_offsets(); (TODO 6.1) two settings that start with "
              "enable.auto. Hint 2: ANSWERS.md. "
              "Then python catchup.py 6 and run it again")
        return ex.done()
    ex.check(rows and not broken, f"archive holds {len(rows):,} JSON lines with partition, offset, key, value",
             f"{broken} line(s) are not JSON with an integer offset", "keep the given line format")
    offs = Counter(r["offset"] for r in rows)
    gaps = want - len(set(offs) & set(range(want)))
    ex.check(gaps == 0, f"every offset 0..{want - 1:,} is archived (no gap)", f"{gaps:,} offset(s) missing",
             "let it run until 'caught up'; Hint 1 (TODO 6.2): a gap after a crash means the commit came BEFORE "
             "the write")
    com = lab.committed("archive", "velib-stations").get(0)
    top = max(offs) + 1 if offs else 0
    ex.check(com is not None and com <= top and com == want,
             f"group archive committed {com:,}, never beyond the last line written" if com is not None else "",
             f"group archive committed {com}, {want:,} expected (and never beyond the file: {top:,})",
             "Hint 1 (TODO 6.1-6.2): enable.auto.commit must be False and commit() runs every 1,000 lines. "
             "Hint 2: ANSWERS.md, TODO 6.2")
    ref = lab.reference("velib-stations")
    vals_ok = rows and all(0 <= r["offset"] < want and r.get("value") == ref[r["offset"]][1].decode() for r in rows) \
        if lab.count("velib-stations") == want else None
    if vals_ok is None:
        ex.skip("values not compared: velib-stations is not the clean replay (python check.py 1)")
    else:
        ex.check(vals_ok, "every archived value is identical to the message of the topic",
                 "some archived values differ from the topic", "write m.value() decoded, unchanged")
    dup = sum(1 for v in offs.values() if v > 1)
    ex.check(dup > 0, f"crash test done: {dup:,} offsets archived twice, none lost (at least once)",
             "crash test not done yet", "python catchup.py 6 (asks), python ex6_archive.py --crash-after 30500, then run it again "
             "(README, exercise 6 steps 2-3)")
    return ex.done()


def ex7(cp):
    ex = Ex(7, "scale out", 4)
    try:
        d = lab.admin().describe_consumer_groups(["activity-board"], request_timeout=10)["activity-board"].result(timeout=15)
        gtype = str(getattr(d, "type", "")).split(".")[-1].split(":")[0]
        if "DEAD" in str(d.state) and not d.members and not lab.committed("activity-board", "station-activity"):
            gtype = ""                                   # the group does not exist yet
    except Exception:  # noqa: BLE001
        gtype = ""
    ex.check(gtype == "CONSUMER", "group activity-board uses the new consumer protocol (KIP-848)",
             f"group activity-board: protocol {gtype}, CONSUMER expected" if gtype else "group activity-board does not exist yet",
             "Hint 1 (TODO 7.1): one consumer setting, group.protocol; its values are classic and …? "
             "Hint 2: ANSWERS.md, TODO 7.1")
    group_caught_up(ex, "activity-board", "station-activity", "ex7_scale_out.py <name>")
    files = sorted(lab.OUT_DIR.glob("ex7_*.json")) if lab.OUT_DIR.exists() else []
    members = []
    for p in files:
        r = fields(p.read_text(encoding="utf-8")) or {}
        members.append((r.get("member", p.stem), set(r.get("partitions_owned", []))))
    busy = [m for m, s in members if s]
    ex.check(len(busy) >= 2, f"{len(busy)} members owned partitions: " + ", ".join(f"{m} {sorted(s)}" for m, s in members),
             f"{len(busy)} member(s) owned partitions, at least 2 expected",
             "run python ex7_scale_out.py A and python ex7_scale_out.py B at the same time, then Ctrl+C both "
             "(Hint 1, TODO 7.2: on_assign adds what it gets to owned and ever)")
    union = set().union(*[s for _, s in members]) if members else set()
    ex.check(union == {0, 1, 2}, "together they covered the 3 partitions", f"partitions covered: {sorted(union)}",
             "Hint 1 (TODO 7.2): on_assign must add every partition it receives to `ever`. Hint 2: ANSWERS.md, TODO 7.2")
    return ex.done()


def ex8(cp):
    ex = Ex(8, "lag monitor", 3)
    try:
        r = subprocess.run([sys.executable, "ex8_lag.py", "--once"], capture_output=True, text=True, timeout=60,
                           cwd=str(lab.HERE), env={**__import__("os").environ, "NO_COLOR": "1"})
    except subprocess.TimeoutExpired:
        ex.ko("ex8_lag.py --once ends within 60 s", "--once must print one table and exit")
        return ex.done()
    ex.check(r.returncode == 0, "python ex8_lag.py --once runs", f"python ex8_lag.py --once failed (exit {r.returncode})",
             (r.stderr.strip().splitlines() or [""])[-1][:160])
    rows = {}
    for ln in r.stdout.splitlines():
        t = ln.split()
        if len(t) == 6 and all(x.lstrip("-").isdigit() for x in t[2:]):
            rows[(t[0], t[1], int(t[2]))] = tuple(int(x) for x in t[3:])
    expect = {}
    for g, topic in [("station-activity", "velib-stations"), ("empty-stations", "velib-stations"),
                     ("alerts", "empty-stations"), ("archive", "velib-stations"), ("validator", "velib-mixed"),
                     ("activity-board", "station-activity")]:
        com, w = lab.committed(g, topic), lab.watermarks(topic) or {}
        for p, off in com.items():
            expect[(g, topic, p)] = (off, w[p][1], w[p][1] - off)
    ex.check(bool(rows), f"it prints {len(rows)} line(s) GROUP TOPIC PARTITION COMMITTED END LAG",
             "no line GROUP TOPIC PARTITION COMMITTED END LAG found", "Hint 1 (TODO 8.1-8.3): table() must return rows; start with the "
             "group ids (TODO 8.1). Hint 2: ANSWERS.md, TODO 8.1")
    if not expect:
        ex.skip("no lab group has committed yet: run exercise 2 first, then check again")
    else:
        wrong = [k for k, v in expect.items() if rows.get(k) != v]
        ex.check(not wrong, f"committed, end and lag are right for the {len(expect)} partitions of the lab groups",
                 f"{len(wrong)} of {len(expect)} lab partitions missing or wrong, e.g. {wrong[0] if wrong else ''}",
                 "Hint 1 (TODO 8.1-8.3): every group (8.1), its committed offsets (8.2), end = high watermark, "
                 "lag = end - committed (8.3). Hint 2: ANSWERS.md")
    return ex.done()


EXERCISES = [ex0, ex1, ex2, ex3, ex4, ex5, ex6, ex7, ex8]


def main():
    global VERBOSE
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("exercise", nargs="?", type=int, choices=range(0, 9), metavar="N")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    VERBOSE = a.verbose
    try:
        lab.admin().list_topics(timeout=5)
    except Exception:  # noqa: BLE001
        print(red(f"No Kafka broker at {lab.BOOTSTRAP}: not started yet.") +
              " Follow the Setup section of README.md (docker compose up -d, then python check_env.py).")
        return 1
    cp = lab.checkpoints()
    todo = [EXERCISES[a.exercise]] if a.exercise is not None else EXERCISES
    results = [f(cp) for f in todo]
    if a.exercise is None:
        passed, total = sum(r.passed for r in results), sum(r.total for r in results)
        wrong, unreached = sum(r.wrong for r in results), sum(r.unreached for r in results)
        empty = sum(r.empty for r in results)
        pct = 100 * passed // total if total else 0           # the bar fills with right checks only
        done = [str(r.n) for r in results if r.passed == r.total]
        print(bold("Whole lab ") + f"[{lab.bar(pct)}] " + counts_line(passed, total, wrong, unreached, empty) +
              dim(f"   exercises complete: {' '.join(done) or 'none yet'}"))
        print(bold(verdict_line("Whole lab", passed, total, wrong, unreached, "every exercise is complete", empty)))
        print(dim("Core path = exercises 0-3; 4-8 go further."))
    else:
        print(dim("Whole lab: python check.py"))
    return 0 if all(r.passed == r.total for r in results) else 1


if __name__ == "__main__":
    try:
        code = main()
    except KeyboardInterrupt:
        code = 1
    # read-only: nothing to flush to Kafka, so leave at once (closing the clients can wait for slow broker answers)
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
