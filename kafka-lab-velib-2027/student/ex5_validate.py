"""Exercise 5: validate at the door. velib-mixed -> velib-clean (valid messages, unchanged) or velib-dlq
(the bad ones, with WHY and WHERE in headers). The validator must never crash, whatever arrives.

    python feed_mixed.py          (given, once: creates the topics and fills velib-mixed)
    python ex5_validate.py
Your part: the TODO 5.x lines. Check: python check.py 5
Stuck on a TODO? README.md, under the exercise: Hint 1 (where to look), then Hint 2 (the shape of the code).
"""
import json  # noqa: F401  (you will need it)

import lab
from lab import dim, yellow

lab.banner(5, "validate at the door", "velib-mixed -> velib-clean | velib-dlq")
lab.require(5)
lab.connect(["velib-mixed", "velib-clean", "velib-dlq"])

# The contract of a station message (the same 5 fields as exercise 1)
FIELDS = {"station_id": str, "num_bikes_available": int, "num_docks_available": int, "is_renting": int,
          "polled_at": str}


def contract_error(raw):
    """TODO 5.1: return None if `raw` (bytes, or None) is a valid station message, else the reason in a few words:
    "empty message" (raw is None) · "not UTF-8" · "not JSON" · "not a JSON object" · "missing field <f>" ·
    "wrong type for <f>" (careful: True is an int in Python) · "empty station_id" · "negative count" (bikes or docks < 0) ·
    "is_renting must be 0 or 1". Never raise: catch the decoding errors."""
    return None


consumer = lab.Consumer({**lab.BASE, "group.id": "validator", "auto.offset.reset": "earliest"})
producer = lab.Producer({**lab.BASE, "enable.idempotence": True})
consumer.subscribe(["velib-mixed"])
progress = lab.Progress(consumer, "messages read", every=500)
clean = bad = 0
try:
    while True:
        m = consumer.poll(1.0)
        if m is None:
            progress.idle()
            continue
        if m.error():
            continue
        why = contract_error(m.value())
        if why is None:
            pass
            # TODO 5.2: forward the message to velib-clean UNCHANGED (same key m.key(), same bytes m.value()); clean += 1
        else:
            pass
            # TODO 5.3: send it to velib-dlq: same key and bytes, plus headers
            #           {"error": why, "source": "<topic>/<partition>/<offset>"} (m.topic(), m.partition(), m.offset());
            #           bad += 1; print(yellow(f"  to DLQ  ...: {why}"))
        producer.poll(0)
        progress.seen(f"{clean:,} clean, {bad} to the DLQ")
except KeyboardInterrupt:
    print(" stopped (Ctrl+C)")
finally:
    consumer.close()
    producer.flush(10)
print(dim(f"{clean:,} clean, {bad} dead letters in this run. Check: python check.py 5"))
