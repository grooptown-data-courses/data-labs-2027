"""Exercise 4 (starter): empty-stations -> console. Print "ALERT: no bike left at <station name>" as soon as a
station becomes empty.  Run: python alert_empty_stations.py --info <data>/raw/stationfeed/station_information/20261116/station_information.json
(the station information file of the dataset: a GBFS document whose "data" -> "stations" items have station_id and name)."""
import argparse
import json

from confluent_kafka import Consumer

from kafka_helpers import BOOTSTRAP, check_broker

ap = argparse.ArgumentParser()
ap.add_argument("--info", required=True)
a = ap.parse_args()
names = {}                     # station_id (text) -> name
# TODO 1: load a.info and fill names

check_broker(["empty-stations"])
c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "alert", "auto.offset.reset": "latest"})
c.subscribe(["empty-stations"])
try:
    while True:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        e = json.loads(m.value())
        # TODO 2: if e["event"] is "BECAME_EMPTY", print the alert with the station name (the id if the name is unknown)
except KeyboardInterrupt:      # Ctrl+C: stop cleanly
    pass
finally:
    c.close()                  # leave the group now (otherwise a restart reads nothing for ~45 s)
