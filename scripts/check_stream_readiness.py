"""Verify a LocalStack price-table write reaches its own DynamoDB stream.

Uses a unique reserved probe key, deletes only that key and checks ownership.
The platform history consumer filters these probes. A successful probe does
not prove historical completeness, and is not a substitute for reconciliation.
"""
from __future__ import annotations

import os
import time
import uuid
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

PROBE_PREFIX = '__PMS_STREAM_PROBE__:'


def wait_for_readiness(dynamodb, streams, *, timeout=60, target_table='price_decision'):
    deadline = time.monotonic() + timeout
    target = dynamodb.describe_table(TableName=target_table)['Table']
    arn = target.get('LatestStreamArn')
    if target.get('TableStatus') != 'ACTIVE' or not arn:
        raise RuntimeError(f'{target_table} does not have an active stream')
    description = streams.describe_stream(StreamArn=arn)['StreamDescription']
    if description.get('StreamStatus') != 'ENABLED' or not description.get('Shards'):
        raise RuntimeError(f'{target_table} stream is not enabled or has no shards')
    open_shards = [s for s in description['Shards'] if not s.get('SequenceNumberRange', {}).get('EndingSequenceNumber')]
    if not open_shards:
        raise RuntimeError(f'{target_table} stream has no open shards')

    while time.monotonic() < deadline:
        token = uuid.uuid4().hex
        probe_id = PROBE_PREFIX + token
        key = {'apartment_id': {'S': probe_id}, 'target_date': {'S': '9999-12-31'}}
        created = False
        try:
            # LATEST is a private read iterator and does not change consumer checkpoints.
            iterators = [streams.get_shard_iterator(StreamArn=arn, ShardId=shard['ShardId'], ShardIteratorType='LATEST')['ShardIterator'] for shard in open_shards]
            dynamodb.put_item(
                TableName=target_table,
                Item={**key, 'pms_stream_probe_token': {'S': token}},
                ConditionExpression='attribute_not_exists(apartment_id) AND attribute_not_exists(target_date)',
            )
            created = True
            until = min(deadline, time.monotonic() + 5)
            while time.monotonic() < until:
                for i, iterator in enumerate(iterators):
                    result = streams.get_records(ShardIterator=iterator, Limit=100)
                    iterators[i] = result.get('NextShardIterator', iterator)
                    for record in result.get('Records', []):
                        image = record.get('dynamodb', {}).get('NewImage', {})
                        if image.get('apartment_id', {}).get('S') == probe_id and image.get('pms_stream_probe_token', {}).get('S') == token:
                            return
                time.sleep(0.5)
        except ClientError:
            # The LocalStack backend may still be starting even after ENABLED.
            pass
        finally:
            if created:
                # Never remove an item if its marker was changed by another writer.
                dynamodb.delete_item(TableName=target_table, Key=key,
                    ConditionExpression='pms_stream_probe_token = :token',
                    ExpressionAttributeValues={':token': {'S': token}})
    raise RuntimeError('No target-table probe was observed on the stream before the deadline')


def main():
    endpoint = os.environ.get('PMS_DYNAMODB_ENDPOINT', '')
    parsed = urlparse(endpoint)
    if parsed.scheme not in ('http', 'https') or parsed.hostname not in ('localstack', 'localhost', '127.0.0.1', '::1'):
        raise SystemExit('PMS_DYNAMODB_ENDPOINT must point to the local emulator')
    region = os.getenv('AWS_DEFAULT_REGION', 'eu-west-1')
    cfg = Config(connect_timeout=3, read_timeout=5, retries={'max_attempts': 1})
    dynamodb = boto3.client('dynamodb', endpoint_url=endpoint, region_name=region, config=cfg)
    streams = boto3.client('dynamodbstreams', endpoint_url=endpoint, region_name=region, config=cfg)
    try:
        wait_for_readiness(dynamodb, streams)
    except Exception as exc:
        raise SystemExit(f'Stream readiness FAILED: {type(exc).__name__}: {exc}') from exc
    print('Stream readiness OK: target-table probe observed; history completeness remains unverified')


if __name__ == '__main__':
    main()
