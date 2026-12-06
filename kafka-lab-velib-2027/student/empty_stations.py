"""Exercise 3 (starter): velib-stations -> empty-stations.
Send an event when a station BECOMES empty (0 bikes) and when it is NO LONGER empty: the message is the station
event with an extra field "event" = "BECAME_EMPTY" or "NO_LONGER_EMPTY". Print "BECAME_EMPTY <id>" etc.
Run: python empty_stations.py --info <data>/raw/stationfeed/station_information/20261116/station_information.json

Same rules as the Day-1 PySpark lab, so that you find the same numbers (784 / 770 on the full replay):
  * keep only stations that are renting (is_renting == 1) and valid (station known in --info, 0 <= bikes <= capacity,
    docks >= 0); ignore the other polls completely (no event, no change of the state);
  * the first valid poll of a station only sets its state (there is no previous poll to compare with).
Why velib-stations and not stations-status (the output of exercise 2)? Exercise 2 only forwards the polls where the
number of free DOCKS changed; a station can stop being empty without its docks changing. Exercises 2 and 3 are two
consumer groups on the same topic: each one receives every message."""
import argparse
import json

from confluent_kafka import Consumer, Producer

from kafka_helpers import BOOTSTRAP, check_broker

ap = argparse.ArgumentParser()
ap.add_argument("--info", required=True)
a = ap.parse_args()
capacity = {str(s["station_id"]): s["capacity"] for s in json.load(open(a.info, encoding="utf-8"))["data"]["stations"]}

check_broker(["velib-stations", "empty-stations"])
c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "empty-stations", "auto.offset.reset": "earliest"})
p = Producer({"bootstrap.servers": BOOTSTRAP})
c.subscribe(["velib-stations"])
was_empty = {}                 # station_id -> True / False (only stations already seen in a valid poll)
try:
    while True:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        e = json.loads(m.value())
        # TODO 1: skip (continue) the poll if the station is not renting or not valid (capacity.get(...) is None,
        #         bikes < 0 or > capacity, docks < 0)
        sid, empty = e["station_id"], e["num_bikes_available"] == 0
        # TODO 2: if sid is already in was_empty and empty differs from was_empty[sid]: set e["event"],
        #         produce to empty-stations (key = sid), call p.poll(0), print the line
        was_empty[sid] = empty
except KeyboardInterrupt:      # Ctrl+C: stop cleanly
    pass
finally:
    c.close()                  # leave the group now (otherwise a restart reads nothing for ~45 s)
    p.flush(5)
