"""Opt-in real S3 probe; run inside the history container with scoped credentials."""
import gzip
import json
import logging
import os
import sys
from uuid import uuid4
sys.path.insert(0, '/app/pms-history')
import boto3
from botocore.exceptions import ClientError, ReadTimeoutError
from history_recovery import RecoveringS3

logging.basicConfig(level=logging.INFO)
region = os.getenv('PMS_HISTORY_REGION', 'eu-west-1')
bucket = os.environ['PMS_HISTORY_BRONZE_BUCKET']
key = 'warehouse/recovery-probes/' + str(uuid4()) + '.jsonl.gz'
body = gzip.compress(b'{"resource_name":"writer-recovery-probe","test":true}\n', mtime=0)
calls = []
class ProbeClient:
    def __init__(self):
        self.client = boto3.client('s3', region_name=region)
    def close(self):
        self.client.close()
    def put_object(self, **request):
        calls.append((request['Key'], request['Body']))
        if len(calls) == 1:
            raise ClientError({'Error': {'Code': 'RequestTimeTooSkewed'}}, 'PutObject')
        result = self.client.put_object(**request)
        if len(calls) == 2:
            raise ReadTimeoutError(endpoint_url='https://s3.eu-west-1.amazonaws.com')
        return result
writer = RecoveringS3(region, factory=ProbeClient)
try:
    writer.put_object(Bucket=bucket, Key=key, Body=body, ContentEncoding='gzip')
    client = boto3.client('s3', region_name=region)
    try:
        response = client.get_object(Bucket=bucket, Key=key)
        try:
            stored = response['Body'].read()
        finally:
            response['Body'].close()
    finally:
        client.close()
    assert stored == body
    assert len(calls) == 3 and all(call == (key, body) for call in calls)
    print(json.dumps({'status':'PASS','attempts':len(calls),'same_key_and_bytes':True,
                      's3_readback_matches':True,'diagnostic_object':key,
                      'note':'synthetic errors; object retained outside Bronze price dataset'}))
finally:
    writer.close()
