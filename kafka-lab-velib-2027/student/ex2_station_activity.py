"""Exercise 2: velib-stations -> station-activity. An event each time the free docks of a station change.

    python ex2_station_activity.py        runs until Ctrl+C; prints "caught up" when it has read everything
Your part: the TODO 2.x lines. Check: python check.py 2
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import json

import lab
from lab import dim

lab.banner(2, "station activity", "velib-stations -> station-activity")
lab.require(2)
lab.connect(["velib-stations", "station-activity"])

consumer = lab.Consumer({**lab.BASE,
                         "group.id": "station-activity",      # given: the name of this consumer group
                         # TODO 2.1: where this group starts the first time (see Exercise 2 in README.md: auto.offset.reset)
                         })
producer = lab.Producer(lab.BASE)
consumer.subscribe(["velib-stations"])
progress = lab.Progress(consumer, "polls read")

last = {}            # station_id -> free docks at its previous poll, e.g. {"101": 12, "102": 0} (starts empty)
events = 0
try:
    while True:
        m = consumer.poll(1.0)
        if m is None:
            progress.idle()
            continue
        if m.error():
            continue
        e = json.loads(m.value())
        sid, docks = e["station_id"], e["num_docks_available"]
        # TODO 2.2: if the station was seen before (sid in last) and its free docks changed:
        #           add e["delta_docks"] = new docks - previous docks   (> 0: bikes returned, < 0: bikes rented)
        #           TODO 2.3: send e to topic station-activity, key = the station id, value = JSON text;
        #                     producer.poll(0); events += 1; print the first 5 events
        last[sid] = docks
        progress.seen(f"{events:,} events sent")
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    consumer.close()     # leave the group now (without it the broker waits ~45 s before giving the partitions away)
    producer.flush(10)
print(dim(f"{events:,} events sent in this run. Check: python check.py 2"))
