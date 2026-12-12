import os
import sys
import json
from confluent_kafka import Producer

event_id, raw_line = sys.argv[1], sys.argv[2]
value = json.dumps({"event_id": event_id, "raw_line": raw_line}, separators=(",", ":"))
errors = []

def ack(err, msg):
    if err:
        errors.append(str(err))

p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
              "acks": "all", "enable.idempotence": True})
p.produce("logs", key=event_id, value=value, callback=ack)
if p.flush(20) or errors:
    raise SystemExit(f"Echec envoi: {errors}")
print("M2| envoye", value)