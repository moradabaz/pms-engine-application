import hashlib,time
from kafka import KafkaConsumer,KafkaProducer,TopicPartition
partition=TopicPartition('payment-events.v1',0)
consumer=KafkaConsumer(bootstrap_servers='kafka:29092',group_id=None,enable_auto_commit=False)
consumer.assign([partition])
end=consumer.end_offsets([partition])[partition]
if end<=0:raise RuntimeError('No original event available; refusing synthetic replacement')
consumer.seek(partition,end-1)
records=[]
until=time.monotonic()+8
while not records and time.monotonic()<until:
 records=[r for batch in consumer.poll(timeout_ms=1000,max_records=1).values() for r in batch]
if len(records)!=1:raise RuntimeError('Expected exactly one existing source event')
record=records[0]
producer=KafkaProducer(bootstrap_servers='kafka:29092',acks='all',retries=3)
try:
 result=producer.send(partition.topic,key=record.key,value=record.value,timestamp_ms=record.timestamp).get(timeout=15)
 print('ONE ORIGINAL EVENT REPLAYED', 'source_offset='+str(record.offset),'new_offset='+str(result.offset),'payload_sha256='+hashlib.sha256(record.value).hexdigest())
finally:
 producer.close(timeout=15)
 consumer.close()
