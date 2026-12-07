"""Part 0.2: a live producer for topic velib-live.      python live_producer.py

Run it in a SECOND terminal, AFTER part0_first_look.py printed "Streaming: ..." (the stream starts at offset
`latest`: what is sent before it started is never shown).
It sends the first 20 polls of the dataset, one poll (200 stations, 200 messages) every 2 seconds: about 40 seconds.
Options: --polls N (default 20), --interval S (default 2).
Same messages as topic velib-stations (key = station id, 5 JSON fields). Broker: 127.0.0.1:9092 or BOOTSTRAP=host:port.
"""
import argparse
import itertools

import kafka_feed as kf
from kafka_feed import bold, dim, green, red

ap = argparse.ArgumentParser(description="Send polls of the dataset to topic velib-live, one every few seconds.")
ap.add_argument("--polls", type=int, default=20, help="number of polls to send (default 20)")
ap.add_argument("--interval", type=float, default=2.0, help="seconds between two polls (default 2)")
a = ap.parse_args()

print(bold(f"Live producer -> topic {kf.LIVE_TOPIC}") + dim(f"   broker {kf.BOOTSTRAP}, {a.polls} polls, one every {a.interval:g} s"))
if kf.LIVE_TOPIC not in kf.topics():
    kf.create_topic(kf.LIVE_TOPIC)
    print(dim(f"  topic {kf.LIVE_TOPIC} created"))


def with_progress(it):
    for i, (polled_at, msgs) in enumerate(it, 1):
        print(f"  poll {i:>2}/{a.polls}  polled_at {polled_at}  {len(msgs)} messages", flush=True)
        yield polled_at, msgs


n_polls, n_msgs, ok, ko = kf.produce(kf.LIVE_TOPIC, with_progress(itertools.islice(kf.polls(), a.polls)),
                                     interval=a.interval, every=0)
print((green("  ✓ ") if not ko else red("  ✗ ")) + f"{n_polls} polls, {ok:,} messages delivered to {kf.LIVE_TOPIC}"
      + (f", {ko} failed" if ko else "") + dim("   (look at the other terminal)"))
