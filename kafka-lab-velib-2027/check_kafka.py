"""Smoke test: is the broker up and can this Python install produce and consume? Run: python check_kafka.py"""
import os
import sys
import uuid

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
topic = "check-" + uuid.uuid4().hex[:8]

# log_level 0: no librdkafka "Connection refused" flood when the broker is down, so the FAIL line stays visible
admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})
try:
    admin.list_topics(timeout=10)
except Exception as e:
    sys.exit(f"FAIL: no broker at {BOOTSTRAP} ({e}). Did you run 'docker compose up -d'?")
for f in admin.create_topics([NewTopic(topic, 1, 1)]).values():
    f.result()

p = Producer({"bootstrap.servers": BOOTSTRAP})
p.produce(topic, key="k", value="hello")
p.flush(10)

c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": topic, "auto.offset.reset": "earliest"})
c.subscribe([topic])
for _ in range(20):
    m = c.poll(1.0)
    if m is not None and not m.error():
        print(f"OK: round trip works (topic={m.topic()} partition={m.partition()} offset={m.offset()} value={m.value().decode()})")
        break
else:
    sys.exit("FAIL: nothing consumed")
c.close()
admin.delete_topics([topic])
