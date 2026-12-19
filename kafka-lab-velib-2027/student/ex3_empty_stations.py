"""Exercise 3: velib-stations -> empty-stations. An event when a station BECOMES empty (0 bikes) and when it is
NO LONGER empty. Same rules as the Day-1 PySpark lab, so the same numbers: 784 / 770.

    python ex3_empty_stations.py
Your part: the TODO 3.x lines. Check: python check.py 3
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import json

import lab
from lab import dim

lab.banner(3, "empty stations", "velib-stations -> empty-stations")
lab.require(3)
lab.connect(["velib-stations", "empty-stations"])
capacity = {sid: s["capacity"] for sid, s in lab.station_info().items()}    # station_id -> number of docks

consumer = lab.Consumer({**lab.BASE, "group.id": "empty-stations", "auto.offset.reset": "earliest"})
producer = lab.Producer(lab.BASE)
consumer.subscribe(["velib-stations"])
progress = lab.Progress(consumer, "polls read")


def usable(e):
    """TODO 3.1: True only if the station rents bikes and the poll is valid (the Day-1 rules):
    is_renting == 1, the station is known (capacity.get(...) is not None),
    0 <= num_bikes_available <= capacity, num_docks_available >= 0."""
    return True


was_empty = {}       # station_id -> True/False at its previous USABLE poll, e.g. {"101": False, "102": True} (starts empty)
counts = {"BECAME_EMPTY": 0, "NO_LONGER_EMPTY": 0}
try:
    while True:
        m = consumer.poll(1.0)
        if m is None:
            progress.idle()
            continue
        if m.error():
            continue
        e = json.loads(m.value())
        progress.seen(f"{counts['BECAME_EMPTY']} became empty, {counts['NO_LONGER_EMPTY']} no longer empty")
        if not usable(e):            # closed or invalid: ignored, the state does not move
            continue
        sid, empty = e["station_id"], e["num_bikes_available"] == 0
        # TODO 3.2: if the station was seen before and `empty` differs from was_empty[sid]:
        #           e["event"] = "BECAME_EMPTY" or "NO_LONGER_EMPTY"; send e to topic empty-stations (key = station id);
        #           producer.poll(0); counts[e["event"]] += 1; print the first 5 events
        was_empty[sid] = empty
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    consumer.close()
    producer.flush(10)
print(dim(f"{counts} in this run. Check: python check.py 3"))
