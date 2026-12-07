"""Fill the Kafka topics of this lab, in one command:   python fill_topic.py

  - velib-stations: created if needed (1 partition), then the replay of the dataset is sent at full speed:
    570 polls of 200 stations = 114 000 messages, in a few seconds. Parts 0, 1, 3 and 4 read it.
  - velib-live: created if needed and left empty (Part 0: live_producer.py feeds it while Spark watches).

Safe to run again: when velib-stations already holds exactly the replay, it does nothing. When it holds something
else (your own Kafka-lab tests, live polls, a word typed in the console producer...), every number of the lab would
change: it says so and offers to delete and recreate the topic (it asks first; --yes answers yes).
It never touches another topic, your code or the files of the lab.

Same messages as the Kafka lab exercise 1 (key = station id, 5 JSON fields, same order): a topic filled by the Kafka
lab passes as is. Broker: 127.0.0.1:9092 (the Kafka lab broker), or export BOOTSTRAP=host:port.
"""
import os
import sys
import time

if "--yes" in sys.argv[1:]:
    os.environ["LAB_YES"] = "1"

import kafka_feed as kf  # noqa: E402
from kafka_feed import bold, dim, green, red, yellow  # noqa: E402

print(bold("Filling the Kafka topics of the Structured Streaming lab") + dim(f"   broker {kf.BOOTSTRAP}"))
kf.replay_files()                                   # stops at once if the dataset is not unzipped
existing = kf.topics()                              # stops at once if no broker answers

# velib-live (Part 0): just make sure it exists.
if kf.LIVE_TOPIC not in existing:
    kf.create_topic(kf.LIVE_TOPIC)
    print(green("  ✓ ") + f"topic {kf.LIVE_TOPIC} created (Part 0: live_producer.py writes into it)")
else:
    print(green("  ✓ ") + f"topic {kf.LIVE_TOPIC} exists ({kf.count(kf.LIVE_TOPIC):,} messages)")

state, detail = kf.topic_state()
if state in ("replay",) or state.startswith("replay_x"):
    print(green("  ✓ ") + f"topic {kf.TOPIC}: {detail}. Nothing to do.")
    if state != "replay":
        print(dim("    (the copies are harmless: the watermark of Part 1 drops them as late)"))
    print(green(bold("Ready: run python check_env.py")))
    sys.exit(0)

if state == "other":
    print(yellow("  ! ") + f"topic {kf.TOPIC}: {detail}.")
    print("    With these messages the numbers of Parts 1-4 cannot match the expected ones.")
    print("    Fix: delete the topic and recreate it with the replay only (your Kafka-lab code is not touched;")
    print("    the Kafka lab's own `python check.py 1` will then say the topic was not filled by your ex1_ingest.py).")
    if not kf.ask(f"Delete and recreate {kf.TOPIC} now?"):
        print(red("  ✗ ") + "nothing changed. Run python fill_topic.py again when you are ready (or call the teacher).")
        sys.exit(1)
    kf.delete_topic(kf.TOPIC)
    print(dim(f"    deleted {kf.TOPIC}"))
    state = "missing"

if state == "missing":
    kf.create_topic(kf.TOPIC)
    print(green("  ✓ ") + f"topic {kf.TOPIC} created (1 partition)")

t0 = time.time()
print(f"  sending the replay to {kf.TOPIC} ...")
n_polls, n_msgs, ok, ko = kf.produce(kf.TOPIC, kf.polls(), interval=0, every=100)
took = time.time() - t0
if ko or ok != n_msgs:
    print(red("  ✗ ") + f"{ok:,} of {n_msgs:,} messages delivered, {ko:,} failed. Run python fill_topic.py again.")
    sys.exit(1)
n = kf.count(kf.TOPIC)
good = n == kf.REPLAY_MESSAGES
print((green("  ✓ ") if good else red("  ✗ ")) +
      f"{n_polls} polls, {ok:,} messages delivered in {took:.0f} s; the topic holds {n:,} messages"
      + ("" if good else f", expected {kf.REPLAY_MESSAGES:,}"))
if not good:
    sys.exit(1)
print(green(bold("Ready: run python check_env.py")))
