"""Exercise 1 (starter): poll the station feed and write ONE message per station to topic velib-stations.

  python ingest_data.py --source <url | station_status JSON file> [--interval 10] [--polls 3]

Message (keep these names exactly: exercise 2 and the Spark Structured Streaming lab read them):
  key   = station_id (text)
  value = JSON {"station_id": "<id as text>", "num_bikes_available": <int>, "num_docks_available": <int>,
                "is_renting": 0 or 1, "polled_at": "<ISO 8601 time of the poll>"}
"""
import argparse
import json
import time
import urllib.request
from datetime import datetime, timezone

from confluent_kafka import Producer

from kafka_helpers import BOOTSTRAP, check_broker

ap = argparse.ArgumentParser()
ap.add_argument("--source", required=True)
ap.add_argument("--interval", type=float, default=10)
ap.add_argument("--polls", type=int, default=0, help="0 = run forever")
a = ap.parse_args()
TOPIC = "velib-stations"
check_broker([TOPIC])


def fetch():
    """Return the list of stations of one poll (the "data" -> "stations" list of a GBFS station_status document)."""
    if a.source.startswith("http"):
        # The Vélib' server answers HTTP 403 to Python's default User-Agent: send a named one (given).
        req = urllib.request.Request(a.source, headers={"User-Agent": "velib-kafka-lab/2027"})
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.load(r)["data"]["stations"]
    with open(a.source) as f:
        return json.load(f)["data"]["stations"]


# enable.idempotence: OFF by default in confluent-kafka (librdkafka), unlike the Java client. With it, a send retried by the
# client after a network error is written once, in order (it implies acks=all). It does NOT remove duplicates your code sends twice.
p = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
n = 0
try:
    while True:
        polled_at = datetime.now(timezone.utc).isoformat()
        for s in fetch():
            # TODO 1: build the message dict with the 5 fields above (station_id as str, is_renting as int)
            # TODO 2: p.produce(TOPIC, key=..., value=json.dumps(...))   Why is the key the station id?
            pass
        p.flush()
        n += 1
        print(f"poll {n} sent (event time {polled_at})")
        if a.polls and n >= a.polls:
            break
        time.sleep(a.interval)
except KeyboardInterrupt:      # Ctrl+C: stop cleanly
    pass
finally:
    p.flush(10)                # send what is still in the producer buffer
