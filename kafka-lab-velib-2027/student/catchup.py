"""Catch-up: put the broker in the state where exercise N starts, so you can go on even if an earlier exercise is not
finished (or is broken).

    python catchup.py N          N = 1 to 8; shows what it will do and asks first
    python catchup.py N --yes    no question (same as LAB_YES=1)

"State where exercise N starts" = what the exercises before N write is there (the reference messages of lab_data/),
and what exercise N itself writes is empty, with its consumer group reset, so that your next run starts clean.
It never touches your .py files. A file written by an exercise (alerts.txt, archive/) is renamed *.bak-<time>.
Stop your running exercise scripts first (Ctrl+C): a consumer group can only be reset when nobody is in it.
"""
import argparse
import shutil
import sys
import time
from datetime import datetime

import lab
from lab import KO, OK, bold, dim, green, red, yellow

# what each exercise writes (topics, consumer group, files)
WRITES = {
    1: {"topics": ["velib-stations"]},
    2: {"topics": ["station-activity"], "group": "station-activity"},
    3: {"topics": ["empty-stations"], "group": "empty-stations"},
    4: {"group": "alerts", "files": [lab.ALERTS_FILE]},
    5: {"topics": ["velib-clean", "velib-dlq"], "group": "validator"},
    6: {"group": "archive", "files": [lab.ARCHIVE_FILE]},
    7: {"group": "activity-board", "files": [lab.OUT_DIR]},
    8: {},
}
# what each exercise reads, and must hold the reference messages when it starts
READS = {1: [], 2: ["velib-stations"], 3: ["velib-stations"], 4: ["empty-stations"], 5: ["velib-mixed"],
         6: ["velib-stations"], 7: ["station-activity"], 8: ["velib-stations", "station-activity", "empty-stations"]}
ALL_PARTS = {**lab.TOPICS, **lab.EX5_TOPICS}


def say(s=""):
    print(s, flush=True)


def is_reference(topic):
    """True if the topic holds exactly the reference messages (same keys and values, in the same order per key)."""
    ref = lab.reference(topic)
    if lab.count(topic) != len(ref):
        return False
    got = lab.read_topic(topic)
    got.sort(key=lambda r: (r[0], r[1]))
    by_key_got, by_key_ref = {}, {}
    for _, _, k, v in got:
        by_key_got.setdefault(k, []).append(v)
    for k, v in ref:
        by_key_ref.setdefault(k, []).append(v)
    return by_key_got == by_key_ref


def problems_before(n):
    """Quick checks (counts only) of what exercise n needs. Returns a list of problems in plain words."""
    md = lab.connect()
    out, missing = [], set()
    for t, parts in lab.TOPICS.items():
        have = lab.partitions(t, md)
        if have is None:
            missing.add(t)
            out.append(f"topic {t} does not exist (exercise 0 creates it)")
        elif have != parts:
            out.append(f"topic {t} has {have} partition(s), {parts} expected")
    cp = lab.checkpoints()
    for t in READS.get(n, []):
        want = cp[t]["messages"]
        have = lab.count(t)
        if have is None:
            if t not in missing:
                out.append(f"topic {t} does not exist" + (" (python feed_mixed.py creates it)" if n == 5 else ""))
        elif have != want:
            out.append(f"{t} holds {have:,} messages, {want:,} expected")
    if n == 1:
        have = lab.count("velib-stations")
        if have:
            out.append(f"velib-stations already holds {have:,} messages: a new run would add them a second time")
    group = WRITES.get(n, {}).get("group")
    if group and READS.get(n):
        src = READS[n][0]
        lag = lab.lag(group, src)
        if lag == 0 and lab.count(src):
            out.append(f"consumer group {group} has already read all of {src}: a new run reads nothing "
                       f"(the catch-up resets the group)")
    return out


def recreate(admin, topic, parts):
    """Delete the topic (if it exists) and create it again, empty."""
    lab.mark_catchup(topic, False)
    if topic in admin.list_topics(timeout=10).topics:
        for _, f in admin.delete_topics([topic], operation_timeout=30).items():
            f.result()
    for _ in range(60):                                  # deletion is asynchronous: retry while "marked for deletion"
        try:
            admin.create_topics([lab.NewTopic(topic, parts, 1)])[topic].result()
            return
        except Exception as e:  # noqa: BLE001
            if "exist" not in str(e).lower() and "marked for deletion" not in str(e):
                sys.exit(red(f"cannot create topic {topic}: {e}"))
            time.sleep(1)
    sys.exit(red(f"topic {topic} is still being deleted after 60 s: run the catch-up again in a minute"))


def ensure(admin, topic, parts):
    md = admin.list_topics(timeout=10)
    have = lab.partitions(topic, md)
    if have == parts:
        return False
    recreate(admin, topic, parts)
    return True


def reset_group(admin, group):
    """Forget the committed offsets of a consumer group (it must have no running member)."""
    existing = {g.group_id for g in admin.list_consumer_groups().result(timeout=10).valid}
    if group not in existing:
        return
    deadline = time.time() + 60
    while True:
        try:
            admin.delete_consumer_groups([group], request_timeout=15)[group].result()
            return
        except Exception as e:  # noqa: BLE001
            if "NON_EMPTY" not in str(e).upper() and "not empty" not in str(e).lower():
                raise
            if time.time() > deadline:
                sys.exit(red(f"consumer group {group} is still in use: stop the script that runs it (Ctrl+C) "
                             f"and run the catch-up again"))
            say(dim(f"  waiting for consumer group {group} to be empty (stop your running script: Ctrl+C)..."))
            time.sleep(5)


def load(topic):
    """Write the reference messages of lab_data/ into the (empty) topic."""
    rows = lab.reference(topic)
    p = lab.Producer({**lab.BASE, "enable.idempotence": True, "linger.ms": 20})
    for k, v in rows:
        while True:
            try:
                p.produce(topic, key=k, value=v)
                break
            except BufferError:
                p.poll(0.1)
    left = p.flush(60)
    if left:
        sys.exit(red(f"{left} message(s) not delivered to {topic}"))
    lab.mark_catchup(topic, True)
    return len(rows)


def move_aside(path):
    if not path.exists():
        return None
    dst = path.with_name(path.name + ".bak-" + datetime.now().strftime("%H%M%S"))
    shutil.move(str(path), str(dst))
    return dst


def plan(n):
    """The list of (description, action) the catch-up for exercise n would do."""
    steps = []
    md = lab.connect()
    for t, parts in lab.TOPICS.items():
        have = lab.partitions(t, md)
        if have != parts:
            steps.append((f"create topic {t} ({parts} partition{'s' if parts > 1 else ''})"
                          + (f", it has {have} now: recreated" if have else ""),
                          lambda a, t=t, parts=parts: ensure(a, t, parts)))
    cp = lab.checkpoints()
    for t in READS.get(n, []):
        want = cp[t]["messages"]
        mine = lab.count(t)
        if mine == want and is_reference(t):
            continue
        what = f"your {mine:,} message(s)" if mine else ("the empty topic" if mine == 0 else "a new topic")
        steps.append((f"{t}: write the {want:,} reference messages (replaces {what})",
                      lambda a, t=t: (recreate(a, t, ALL_PARTS[t]), load(t))))
    w = WRITES.get(n, {})
    for t in w.get("topics", []):
        c = lab.count(t)
        if c is None and t not in lab.TOPICS:
            steps.append((f"create topic {t}", lambda a, t=t: recreate(a, t, ALL_PARTS[t])))
        elif c:
            steps.append((f"{t}: empty it (exercise {n} writes it; it holds {c:,} message(s) now)",
                          lambda a, t=t: recreate(a, t, ALL_PARTS[t])))
    if w.get("group"):
        steps.append((f"reset consumer group {w['group']} (your next run reads from the beginning)",
                      lambda a, g=w["group"]: reset_group(a, g)))
    for f in w.get("files", []):
        if f.exists():
            steps.append((f"rename {f.relative_to(lab.HERE)} to {f.name}.bak-<time> (kept, not deleted)",
                          lambda a, f=f: move_aside(f)))
    return steps


def run(n, confirm=True):
    steps = plan(n)
    say(bold(f"Catch-up to the start of exercise {n}"))
    if not steps:
        say(f"  {OK} nothing to do: the broker is already in the state exercise {n} starts from.")
        return True
    for d, _ in steps:
        say(f"  • {d}")
    if confirm and not lab.ask("Do it?"):
        say("Nothing done.")
        return False
    a = lab.admin()
    t0 = time.time()
    for d, act in steps:
        act(a)
        say(f"  {OK} {d}")
    say(green(f"Done in {time.time() - t0:.0f} s.") + f" Now run exercise {n}" +
        (f" (python ex{n}_*.py)." if n else "."))
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("exercise", type=int, choices=range(1, 9), metavar="N", help="1 to 8")
    ap.add_argument("--yes", action="store_true", help="do not ask")
    a = ap.parse_args()
    ok = run(a.exercise, confirm=not a.yes)
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(red(" stopped") + f" {KO}")
    except SystemExit:
        raise
    except Exception as e:  # noqa: BLE001
        sys.exit(yellow(f"catch-up failed: {type(e).__name__}: {e}"))
