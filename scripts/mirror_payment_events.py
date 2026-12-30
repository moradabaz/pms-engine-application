"""At-least-once tail of the live payment topic into the recovery topic."""
import os
import time
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.structs import OffsetAndMetadata

bootstrap = os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092')
source = os.getenv('PMS_PAYMENT_SOURCE_TOPIC', 'payment-events.v1')
target = os.getenv('PMS_PAYMENT_REPLAY_TOPIC', 'price-engine-payment-replay-live.v2')
start = int(os.environ['PMS_PAYMENT_REPLAY_START_OFFSET'])
group = os.getenv('PMS_PAYMENT_MIRROR_GROUP', 'pms-payment-replay-mirror-v1')
partition = TopicPartition(source, 0)
consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=group,
                         enable_auto_commit=False, max_poll_records=500)
consumer.assign([partition])
committed = consumer.committed(partition)
position = start if committed is None else committed
consumer.seek(partition, position)
producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all', retries=10)
print(f'mirroring {source}[0] from offset {position} to {target}', flush=True)
try:
    while True:
        for batch in consumer.poll(timeout_ms=1000, max_records=500).values():
            for record in batch:
                producer.send(target, key=record.key, value=record.value).get(timeout=30)
                consumer.commit({
                    partition: OffsetAndMetadata(
                        record.offset + 1, None, record.leader_epoch
                    )
                })
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    consumer.close()
    producer.close()
