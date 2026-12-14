"""Exercise 6: archive velib-stations to a file, and commit only what is written (at least once).

    python ex6_archive.py                      archive until Ctrl+C
    python ex6_archive.py --crash-after 30500  crash test: dies (kill -9 style) after 30,500 lines, then run it again
Your part: the TODO 6.x lines. Check: python check.py 6
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import argparse
import json
import os

import lab
from lab import dim, red

ap = argparse.ArgumentParser()
ap.add_argument("--crash-after", type=int, default=0, help="crash test: stop dead after N lines (no clean exit)")
a = ap.parse_args()

lab.banner(6, "archive", "velib-stations -> archive/velib-stations.jsonl")
lab.require(6)
lab.connect(["velib-stations"])

consumer = lab.Consumer({**lab.BASE, "group.id": "archive", "auto.offset.reset": "earliest",
                         # TODO 6.1: two settings, so that the position is saved only when WE decide, and only for
                         #           messages we marked as done (see Exercise 6 in README.md: the commit settings)
                         })
consumer.subscribe(["velib-stations"])
progress = lab.Progress(consumer, "messages read")
lab.ARCHIVE_FILE.parent.mkdir(exist_ok=True)
written = uncommitted = 0


def commit():
    """Save the group's position in Kafka (synchronous: wait for the broker's answer). Given."""
    global uncommitted
    if uncommitted:
        consumer.commit(asynchronous=False)
        uncommitted = 0


try:
    with open(lab.ARCHIVE_FILE, "a", encoding="utf-8") as out:
        while True:
            m = consumer.poll(1.0)
            if m is None:
                commit()                            # nothing new: a good moment to save the position
                progress.idle()
                continue
            if m.error():
                continue
            # where the message comes from + the value as received (raw archive: no parsing, never crashes). Given.
            line = {"partition": m.partition(), "offset": m.offset(),
                    "key": m.key().decode("utf-8", "replace") if m.key() is not None else None,
                    "value": m.value().decode("utf-8", "replace") if m.value() is not None else None}
            # TODO 6.2: in THIS order: 1. write json.dumps(line, ensure_ascii=False) + "\n" to `out` and flush it,
            #           2. mark the message as done: consumer.store_offsets(message=m), 3. uncommitted += 1 and
            #           written += 1, 4. every 1,000 lines: commit()
            if a.crash_after and written >= a.crash_after:
                print(red(f"  CRASH after {written:,} lines (no commit, no close)"), flush=True)
                os._exit(1)                         # like kill -9: no finally, no commit
            progress.seen(f"{written:,} lines written")
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    commit()
    consumer.close()
print(dim(f"{written:,} lines written in this run. Check: python check.py 6"))
