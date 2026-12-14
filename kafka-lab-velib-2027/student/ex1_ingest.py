"""Exercise 1: ingest the station feed into topic velib-stations (one message per station per poll).

    python ex1_ingest.py                       the replay of the dataset: 570 polls (2 days) in about a minute
    python ex1_ingest.py --live                the live Vélib' feed, into topic velib-live (never into velib-stations)
    options: --source <folder|file|url> --topic <name> --interval <s> --polls <n>
Your part: the TODO 1.x lines. Check: python check.py 1
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import argparse
import json
import sys

import lab
from lab import bold, dim, green, red, yellow

ap = argparse.ArgumentParser()
ap.add_argument("--live", action="store_true", help="poll the live feed (topic velib-live, every 60 s)")
ap.add_argument("--source", help="folder of station_status files, one JSON file, or a URL (default: the replay)")
ap.add_argument("--topic", help="default velib-stations (velib-live with --live)")
ap.add_argument("--interval", type=float, help="seconds between polls (default 0.1 for the replay, 60 live)")
ap.add_argument("--polls", type=int, default=0, help="stop after N polls (0 = all)")
a = ap.parse_args()
source = a.source or (lab.LIVE_URL if a.live else lab.REPLAY_DIR)
topic = a.topic or ("velib-live" if a.live else "velib-stations")
interval = a.interval if a.interval is not None else (60 if a.live else 0.1)

lab.banner(1, "ingest", f"feed -> {topic}")
if topic == "velib-stations":
    lab.require(1)
lab.connect([topic])

# TODO 1.1: make this producer idempotent (one setting: see Exercise 1 in README.md)
producer = lab.Producer({**lab.BASE})

delivered, failed = 0, 0


def on_delivery(err, msg):
    """Called by producer.poll() / flush() once the broker has answered for one message.
    err is None when the message is stored by the broker."""
    global delivered, failed
    # TODO 1.4: count the delivered and the failed messages (print the error of the first failures)


n_msgs, n_polls = 0, 0
try:
    for polled_at, stations in lab.read_polls(source, interval=interval, polls=a.polls):
        for s in stations:
            sid = str(s["station_id"])
            # TODO 1.2: the message: a dict with exactly these 5 fields (exercise 2 and the Spark lab read them)
            #   station_id (text) · num_bikes_available (int) · num_docks_available (int)
            #   is_renting (int 0/1, from s.get("is_renting", 1)) · polled_at (the text given by read_polls)
            msg = None
            if msg is None:
                continue
            # TODO 1.3: send it to `topic`: key = the station id, value = the JSON text of msg,
            #           on_delivery=on_delivery. Then call producer.poll(0) to serve the callbacks.
            #           If produce() raises BufferError (local queue full, e.g. with --interval 0), the buffer is
            #           waiting for the broker: call producer.poll(1), then produce() the same message again.
            n_msgs += 1
        n_polls += 1
        if n_polls % 50 == 0 or a.live:
            print(dim(f"  poll {n_polls:>4}  event time {polled_at}  {n_msgs:>8,} messages sent"), flush=True)
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    left = producer.flush(30)        # wait until every buffered message is delivered (or failed)

print(bold(f"{n_polls} polls, {n_msgs:,} messages sent to {topic}: ") +
      green(f"{delivered:,} delivered") + (red(f", {failed:,} failed") if failed else "") +
      (red(f", {left} still in the buffer") if left else ""))
if n_msgs == 0:
    print(yellow("0 messages sent: fill TODO 1.2 (the message) and TODO 1.3 (send it)."))
elif delivered == 0 and not failed and not left:
    print(yellow("0 delivered? The callback counts them: TODO 1.4."))
print(dim("Check: python check.py 1"))
sys.exit(1 if failed or left else 0)
