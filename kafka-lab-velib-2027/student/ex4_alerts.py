"""Exercise 4: empty-stations -> alerts. Print an alert, with the station NAME, each time a station becomes empty,
and append it to alerts.txt.

    python ex4_alerts.py
Your part: the TODO 4.x lines. Check: python check.py 4
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import json

import lab
from lab import dim, yellow

lab.banner(4, "alerts", "empty-stations -> console + alerts.txt")
lab.require(4)
lab.connect(["empty-stations"])
names = {sid: s["name"] for sid, s in lab.station_info().items()}     # station_id -> name (a small static table)

consumer = lab.Consumer({**lab.BASE,
                         "group.id": "alerts",
                         # TODO 4.1: read the events already in the topic the first time (and answer Q4.1)
                         })
consumer.subscribe(["empty-stations"])
progress = lab.Progress(consumer, "events read", every=500)
alerts = 0
with open(lab.ALERTS_FILE, "a", encoding="utf-8") as out:
    try:
        while True:
            m = consumer.poll(1.0)
            if m is None:
                progress.idle()
                continue
            if m.error():
                continue
            e = json.loads(m.value())
            # TODO 4.2: only for BECAME_EMPTY events: the line
            #   ALERT <polled_at> no bike left at <station name> (station <station_id>)
            #   name = names.get(station_id, "unknown station"); write the line + "\n" to `out`;
            #   alerts += 1; print the first 10 lines (in yellow: print(yellow("  " + line)))
            progress.seen(f"{alerts} alerts")
    except KeyboardInterrupt:
        print(" stopped (Ctrl+C)")
    finally:
        consumer.close()
print(dim(f"{alerts} alerts in this run, written to alerts.txt. Check: python check.py 4"))
