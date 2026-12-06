"""Exercise 2 (starter): velib-stations -> stations-status.
When the number of free docks of a station CHANGES, send the message to stations-status with an extra field
"delta_docks" (> 0: bikes returned, < 0: bikes rented) and print a line like "-3 station 17486876370"."""
import json

from confluent_kafka import Consumer, Producer

from kafka_helpers import BOOTSTRAP, check_broker

check_broker(["velib-stations", "stations-status"])
c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "stations-activity", "auto.offset.reset": "earliest"})
p = Producer({"bootstrap.servers": BOOTSTRAP})
c.subscribe(["velib-stations"])
last = {}                      # station_id -> free docks at its previous message
try:
    while True:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        e = json.loads(m.value())
        sid, docks = e["station_id"], e["num_docks_available"]
        # TODO: if sid is in last and the value changed: add e["delta_docks"], produce to stations-status (key = sid),
        #       call p.poll(0), print the line
        last[sid] = docks
except KeyboardInterrupt:      # Ctrl+C: stop cleanly
    pass
finally:
    c.close()                  # leave the group now (otherwise a restart reads nothing for ~45 s)
    p.flush(5)
