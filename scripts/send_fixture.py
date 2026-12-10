"""One-shot fixture replay, not the student's continuous producer."""
import os,json
from pathlib import Path
from confluent_kafka import Producer
p=Producer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','localhost:9092'),'acks':'all','enable.idempotence':True})
errors=[]
def ack(err,msg):
    if err: errors.append(str(err))
for line in Path('/workspace/fixtures/kafka_messages.jsonl').read_text().splitlines():
    e=json.loads(line)
    p.produce('logs',key=e['event_id'],value=line,callback=ack)
    p.poll(0)
if p.flush(20) or errors: raise SystemExit(f'Unsent or failed messages: {errors}')
print('Fixture delivery acknowledged')
