"""Exercise 7: scale out. Run this consumer 2, 3, then 4 times (one terminal each) in the SAME group on the
3 partitions of station-activity, and watch Kafka share the partitions between them.

    python ex7_scale_out.py A        (terminal 1)
    python ex7_scale_out.py B        (terminal 2), then C, D...
Your part: the TODO 7.x lines. Check: python check.py 7   (after stopping them all with Ctrl+C)
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import argparse
import json
import time

import lab
from lab import bold, dim, green, yellow  # noqa: F401  (green: for your print in TODO 7.2)

ap = argparse.ArgumentParser()
ap.add_argument("name", help="a name for this member, e.g. A, B, C")
ap.add_argument("--slow", type=float, default=0.002, help="seconds of 'work' per message (to see the sharing live)")
a = ap.parse_args()

lab.banner(7, f"scale out, member {a.name}", "station-activity (3 partitions) -> group activity-board")
lab.require(7)
lab.connect(["station-activity"])
owned = set()        # partitions this member owns now
ever = set()         # partitions this member owned at some point
per_partition = {}


def on_assign(consumer, partitions):
    """Called by poll() when the group gives this member partitions (a list of TopicPartition)."""
    # TODO 7.2: got = sorted(p.partition for p in partitions); add them to `owned` and to `ever`, then print, e.g.
    #           print(green(f"  [{a.name}] + partitions {got}   now owns {sorted(owned)}"))


def on_revoke(consumer, partitions):
    """Called when the group takes partitions back (another member joined, or this one leaves). Given."""
    lost = sorted(p.partition for p in partitions)
    owned.difference_update(lost)
    if lost:
        print(yellow(f"  [{a.name}] - partitions {lost}   now owns {sorted(owned)}"), flush=True)


consumer = lab.Consumer({**lab.BASE, "group.id": "activity-board", "auto.offset.reset": "earliest",
                         # TODO 7.1: use the next-generation consumer group protocol (KIP-848)
                         })
consumer.subscribe(["station-activity"], on_assign=on_assign, on_revoke=on_revoke)
progress = lab.Progress(consumer, "events read", every=2000)
try:
    while True:
        m = consumer.poll(1.0)
        if m is None:
            progress.idle()
            continue
        if m.error():
            continue
        per_partition[m.partition()] = per_partition.get(m.partition(), 0) + 1
        time.sleep(a.slow)                           # pretend each event costs a little work
        progress.seen(f"per partition {dict(sorted(per_partition.items()))}")
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    consumer.close()
    lab.OUT_DIR.mkdir(exist_ok=True)
    (lab.OUT_DIR / f"ex7_{a.name}.json").write_text(json.dumps(
        {"member": a.name, "partitions_owned": sorted(ever), "messages_per_partition": per_partition}))
print(bold(f"[{a.name}] read {sum(per_partition.values()):,} events: {dict(sorted(per_partition.items()))}"))
print(dim("Check: python check.py 7"))
