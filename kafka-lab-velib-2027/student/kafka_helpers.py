"""Small helpers given to you (do not change): connect to the broker and stop cleanly.
BOOTSTRAP defaults to 127.0.0.1:9092 (the broker of docker-compose.yml); override with: export BOOTSTRAP=host:port"""
import os
import sys

from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")


def check_broker(topics):
    """Stop with a clear message if the broker is down or a topic is missing.
    (Without this check, poll() just returns None forever and you see nothing.)"""
    try:
        md = AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=5)
    except Exception as err:
        sys.exit(f"No Kafka broker at {BOOTSTRAP} ({err}). Start it: docker compose up -d   (then: docker ps)")
    missing = [t for t in topics if t not in md.topics]
    if missing:
        sys.exit(f"Topic(s) {', '.join(missing)} do not exist on {BOOTSTRAP}: create them first (README §2).")
