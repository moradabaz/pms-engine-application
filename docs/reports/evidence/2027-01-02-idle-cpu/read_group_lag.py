import json
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient
admin=KafkaAdminClient(bootstrap_servers='kafka:29092')
consumer=KafkaConsumer(bootstrap_servers='kafka:29092',group_id=None,enable_auto_commit=False)
try:
 for group in ('pms-payment-replay-mirror-v4','pms-ui-price-history-v1','pms-price-rebuild-live-v4','pms-market-rebuild-1'):
  offsets=admin.list_consumer_group_offsets(group)
  ends=consumer.end_offsets(list(offsets)) if offsets else {}
  print(json.dumps({'group':group,'total_committed_lag':sum(ends[p]-v.offset for p,v in offsets.items()),'partitions':[{'topic':p.topic,'partition':p.partition,'committed':v.offset,'end':ends[p],'lag':ends[p]-v.offset} for p,v in offsets.items()]}))
 print('price_history_topic_end',consumer.end_offsets([__import__('kafka').TopicPartition('price-decision-events.v1',0)]))
finally:
 admin.close()
 consumer.close()
