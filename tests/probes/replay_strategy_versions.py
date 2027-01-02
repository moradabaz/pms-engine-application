"""Replay original strategy messages without inserting/updating any PMS rows."""
import json
import sys
import time
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

current, previous = map(int, sys.argv[1:])
partition = TopicPartition('pricing-strategies.v1', 0)
consumer = KafkaConsumer(bootstrap_servers='kafka:29092', group_id=None, enable_auto_commit=False)
consumer.assign([partition])
begin = consumer.beginning_offsets([partition])[partition]
end = consumer.end_offsets([partition])[partition]
consumer.seek(partition, begin)
found = {}
until = time.monotonic()+10
while consumer.position(partition) < end and time.monotonic() < until:
    for batch in consumer.poll(timeout_ms=1000).values():
        for record in batch:
            event = json.loads(record.value)
            if event.get('apartment_id') == 'APT-001' and event.get('version') in (current, previous):
                found[event['version']] = record
assert set(found) == {current, previous}, 'Original strategy records unavailable; refusing fabricated events'
producer = KafkaProducer(bootstrap_servers='kafka:29092', acks='all', retries=3)
try:
    for version in (current, previous, current):
        record = found[version]
        receipt = producer.send(partition.topic, key=record.key, value=record.value,
                                timestamp_ms=record.timestamp).get(timeout=15)
    print(json.dumps({'replayed_versions': [current, previous, current], 'next_offset': receipt.offset+1}))
finally:
    producer.close(timeout=15)
    consumer.close()
