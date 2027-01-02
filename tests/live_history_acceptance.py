"""Read-only last-decision reconciliation; run inside the history container."""
from datetime import datetime, timezone
import gzip
import json
import os
import re
import sys
import time

import boto3
from kafka import KafkaConsumer, TopicPartition
import psycopg

sys.path.insert(0,'/app/pms-history')
from history_checkpoint import postgres_uri

topic='price-decision-events.v1'
consumer=KafkaConsumer(bootstrap_servers='kafka:29092',enable_auto_commit=False,group_id=None)
partition=TopicPartition(topic,0)
consumer.assign([partition])
end=consumer.end_offsets([partition])[partition]
assert end>0
consumer.seek(partition,end-1)
messages=consumer.poll(timeout_ms=5000,max_records=1).get(partition,[])
assert messages and messages[0].offset==end-1
message=messages[0]
event=json.loads(message.value)
consumer.close()
with psycopg.connect(postgres_uri()) as connection:
    deadline=time.monotonic()+30
    while True:
        checkpoint=connection.execute("select next_offset from iceberg_catalog.price_history_offsets where consumer_name='pms-price-history-bronze-v1' and topic=%s and partition_id=0",(topic,)).fetchone()[0]
        if checkpoint>=end:break
        assert time.monotonic()<deadline,'Bronze did not reach Kafka end'
        time.sleep(1)
    projected=connection.execute('select count(*) from pms.price_decision_history where decision_id=%s',(event['decision_id'],)).fetchone()[0]
    assert projected==1,'Last decision absent from UI projection'
date=datetime.fromtimestamp(message.timestamp/1000,timezone.utc).date().isoformat()
bucket=os.environ['PMS_HISTORY_BRONZE_BUCKET']
prefix=f'warehouse/bronze/price-decisions/ingest_date={date}/resource_name={topic}/kafka_partition=0/'
s3=boto3.client('s3',region_name=os.getenv('PMS_HISTORY_REGION','eu-west-1'))
found=False
matched_key=None
try:
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket,Prefix=prefix):
        for item in page.get('Contents',[]):
            match=re.search(r'offset_start=(\d+)_offset_end_exclusive=(\d+)',item['Key'])
            if not match or not int(match[1])<=message.offset<int(match[2]):continue
            response=s3.get_object(Bucket=bucket,Key=item['Key'])
            try:body=response['Body'].read()
            finally:response['Body'].close()
            for line in gzip.decompress(body).splitlines():
                row=json.loads(line)
                if row['kafka_offset']==message.offset and json.loads(row['payload'])['decision_id']==event['decision_id']:
                    found=True;matched_key=item['Key']
    assert found,'Last Kafka decision absent from S3 objects'
finally:s3.close()
ddb=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
try:
    item=ddb.get_item(TableName='price_decision',ConsistentRead=True,Key={'apartment_id':{'S':event['apartment_id']},'target_date':{'S':event['target_date']}})['Item']
    assert item['decision_id']['S']==event['decision_id'],'DynamoDB latest decision differs'
finally:ddb.close()
print(json.dumps({'status':'PASS','kafka_end':end,'bronze_next_offset':checkpoint,'decision_id':event['decision_id'],
                  'ui_projection_rows':projected,'dynamodb_matches':True,'s3_object':matched_key}))
