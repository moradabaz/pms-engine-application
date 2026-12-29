"""Copy a bounded snapshot of payment-events.v1 into a fresh recovery topic.

The printed offset is the exact handoff point for mirror_payment_events.py:
the snapshot copies offsets [beginning, end), while the mirror starts at end.
"""
import os
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

bootstrap = os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092')
source = os.getenv('PMS_PAYMENT_SOURCE_TOPIC', 'payment-events.v1')
target = os.getenv('PMS_PAYMENT_REPLAY_TOPIC', 'price-engine-payment-replay.v1')
partition = TopicPartition(source, 0)
consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None,
                         enable_auto_commit=False, auto_offset_reset='earliest')
consumer.assign([partition])
beginning = consumer.beginning_offsets([partition])[partition]
end = consumer.end_offsets([partition])[partition]
consumer.seek(partition, beginning)
producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all', retries=10)
copied = 0
while consumer.position(partition) < end:
    for batch in consumer.poll(timeout_ms=5000, max_records=500).values():
        for record in batch:
            if record.offset >= end:
                continue
            producer.send(target, key=record.key, value=record.value).get(timeout=30)
            copied += 1
producer.flush()
consumer.close()
producer.close()
print(f'copied={copied} source_start={beginning} mirror_start={end}', flush=True)
