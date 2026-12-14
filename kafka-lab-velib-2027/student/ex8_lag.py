"""Exercise 8: the consumer lag monitor. For every consumer group: what it has committed, where the topic ends, and
the lag (what it still has to read), per partition.

    python ex8_lag.py            refresh every 2 s (Ctrl+C to stop)
    python ex8_lag.py --once     one table, then exit (check.py 8 runs this)
Your part: the TODO 8.x lines. Check: python check.py 8
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import argparse
import time

import lab
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition  # noqa: F401  (you will need them)
from lab import bold, dim, green, red

ap = argparse.ArgumentParser()
ap.add_argument("--once", action="store_true")
ap.add_argument("--every", type=float, default=2.0)
a = ap.parse_args()
lab.connect()
admin = lab.admin()
# a consumer used only to ask for the end offsets: it joins no group and commits nothing
probe = lab.Consumer({**lab.BASE, "group.id": "lag-monitor-probe", "enable.auto.commit": False, "log_level": 0})


def table():
    """Return a list of rows (group, topic, partition, committed, end, lag), one per partition a group committed."""
    rows = []
    # TODO 8.1: the ids of every consumer group: admin.list_consumer_groups().result(timeout=10).valid
    #           is a list of objects with a .group_id
    groups = []
    for g in groups:
        pass
        # TODO 8.2: its committed offsets:
        #   res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)])[g].result()
        #   res.topic_partitions = TopicPartition objects (.topic, .partition, .offset); skip offset < 0
        # TODO 8.3: for each: lo, hi = probe.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
        #           rows.append((g, topic, partition, committed, hi, hi - committed))
    return rows


def show(rows):
    """Given: print the table (6 columns: check.py 8 reads them)."""
    print(bold(f"{'GROUP':<20} {'TOPIC':<18} {'PARTITION':>9} {'COMMITTED':>10} {'END':>10} {'LAG':>8}"))
    for g, t, p, c, e, lag in rows:
        colour = green if lag == 0 else red
        print(f"{g:<20} {t:<18} {p:>9} {c:>10} {e:>10} " + colour(f"{lag:>8}"))
    print(dim(f"{len(rows)} partitions, total lag {sum(r[5] for r in rows):,}"), flush=True)


try:
    while True:
        show(table())
        if a.once:
            break
        time.sleep(a.every)
        print()
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    probe.close()
