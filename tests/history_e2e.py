"""Disposable integration rehearsal: DynamoDB Streams -> Iceberg -> emulated S3.

Requires the pms-platform-history image, existing demo network, API container
and an available synthetic price decision. Creates uniquely named Docker resources and removes only those
resources in finally. It does not connect to real AWS or reset demo volumes.
"""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
TOKEN = uuid.uuid4().hex[:10]
LAB = f'pms-history-test-{TOKEN}'
CONSUMER = f'pms-history-consumer-test-{TOKEN}'
POSTGRES = f'pms-history-postgres-test-{TOKEN}'
NETWORK = 'pms-engine-application_default'
COMPOSE = ['docker', 'compose', '-f', 'compose.yml', '-f', 'compose.cdc.yml', '-f', 'compose.engine.yml', '--profile', 'cdc', '--profile', 'engine']


def run(args, *, input_text=None, timeout=60, check=True):
    return subprocess.run(args, cwd=ROOT, input=input_text, text=True, capture_output=True, timeout=timeout, check=check)


def wait_for(check, description, timeout=75):
    deadline = time.monotonic() + timeout
    last = ''
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except (subprocess.SubprocessError, ValueError, KeyError) as exc:
            last = str(exc)
        time.sleep(1)
    raise RuntimeError(f'Timed out waiting for {description}: {last}')


def lab_python(code, input_text=None):
    return run(['docker', 'exec', '-i', LAB, 'python', '-c', code], input_text=input_text)


def row_count():
    code = ("import sys; sys.path.insert(0,'/app/pms-history'); "
            "from lakehouse_consumer.settings import ConsumerSettings; "
            "from run_postgres_catalog import postgres_catalog; s=ConsumerSettings(); "
            "print(postgres_catalog(s).load_table(s.iceberg_identifier).scan().to_arrow().num_rows)")
    return int(run(['docker', 'exec', CONSUMER, '/app/.venv/bin/python', '-c', code]).stdout.strip())


def main():
    try:
        source = ("import boto3,json; d=boto3.client('dynamodb',endpoint_url='http://localstack:4566',"
                  "region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test'); "
                  "items=d.scan(TableName='price_decision',Limit=1)['Items']; "
                  "assert items, 'No synthetic price in the demo'; print(json.dumps(items[0]))")
        item = json.loads(run(COMPOSE + ['exec', '-T', 'api', 'python', '-c', source]).stdout)
        run(['docker', 'run', '-d', '--name', POSTGRES, '--network', NETWORK, '--memory', '512m',
             '-e', 'POSTGRES_DB=pms', '-e', 'POSTGRES_USER=pms', '-e', 'POSTGRES_PASSWORD=local-test', 'postgres:16.9'])
        wait_for(lambda: run(['docker', 'exec', POSTGRES, 'pg_isready', '-U', 'pms', '-d', 'pms'], check=False).returncode == 0, 'isolated PostgreSQL')
        run(['docker', 'exec', POSTGRES, 'psql', '-U', 'pms', '-d', 'pms', '-c', 'CREATE SCHEMA iceberg_catalog'])
        run(['docker', 'run', '-d', '--name', LAB, '--network', NETWORK, '--memory', '1g',
             '-e', 'SERVICES=dynamodb,dynamodbstreams,kinesis,s3', '-e', 'AWS_DEFAULT_REGION=eu-west-1',
             '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test',
             '-v', f'{ROOT}/vendor/pms-price-engine/infra/localstack/init-aws.sh:/etc/localstack/init/ready.d/init-aws.sh:ro',
             '-v', f'{ROOT}/scripts/check_stream_readiness.py:/opt/pms-check-stream.py:ro', 'localstack/localstack:3.4'])
        def ready():
            result = run(['docker', 'exec', LAB, 'curl', '-sf', 'http://localhost:4566/_localstack/init/ready'], check=False, timeout=5)
            if result.returncode:
                return False
            status = json.loads(result.stdout)
            if status.get('completed') and any(x.get('state') != 'SUCCESSFUL' for x in status.get('scripts', [])):
                raise RuntimeError('LocalStack init script failed')
            return status.get('completed', False)
        wait_for(ready, 'isolated emulator startup')
        run(['docker', 'exec', '-e', 'PMS_DYNAMODB_ENDPOINT=http://localhost:4566', LAB, 'python', '/opt/pms-check-stream.py'], timeout=90)
        run(['docker', 'run', '-d', '--name', CONSUMER, '--network', NETWORK, '--memory', '768m',
             '-e', f'LAKEHOUSE_CONSUMER_DYNAMODB_ENDPOINT_URL=http://{LAB}:4566',
             '-e', f'LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://{LAB}:4566',
             '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test',
             '-e', f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{POSTGRES}:5432/pms?options=-csearch_path%3Diceberg_catalog',
             'pms-platform-history:0.1'])
        wait_for(lambda: 'consumer_starting' in run(['docker', 'logs', CONSUMER], check=False).stdout, 'history consumer')
        write = ("import boto3,json,sys; c=boto3.client('dynamodb',endpoint_url='http://localhost:4566',"
                 "region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test'); "
                 "c.put_item(TableName='price_decision',Item=json.load(sys.stdin))")
        def put(value):
            lab_python(write, json.dumps(value))
        put(item)
        wait_for(lambda: row_count() == 1, 'first Iceberg decision')
        check_schema = run(['docker', 'exec', POSTGRES, 'psql', '-U', 'pms', '-d', 'pms', '-t', '-A', '-c',
                            "SELECT count(*) FROM information_schema.tables WHERE table_schema='iceberg_catalog' AND table_name IN ('iceberg_tables','iceberg_namespace_properties')"])
        assert check_schema.stdout.strip() == '2', 'Iceberg metadata tables are missing from their dedicated schema'
        put(item)
        item['decision_id'] = {'S': str(uuid.uuid4())}
        put(item)
        wait_for(lambda: row_count() == 2, 'deduplication and a second decision')
        run(['docker', 'restart', CONSUMER])
        item['decision_id'] = {'S': str(uuid.uuid4())}
        put(item)
        wait_for(lambda: row_count() == 3, 'consumer restart and third decision')
        # A controlled database restart exercises catalog persistence, not a
        # complete host failure or a LocalStack stream recovery.
        run(['docker', 'stop', CONSUMER])
        run(['docker', 'restart', POSTGRES])
        wait_for(lambda: run(['docker', 'exec', POSTGRES, 'pg_isready', '-U', 'pms', '-d', 'pms'], check=False).returncode == 0, 'PostgreSQL restart')
        run(['docker', 'start', CONSUMER])
        item['decision_id'] = {'S': str(uuid.uuid4())}
        put(item)
        wait_for(lambda: row_count() == 4, 'PostgreSQL catalog restart and fourth decision')
        print('OK: isolated Streams → S3/Iceberg, duplicate replay, consumer and PostgreSQL catalog restarts')
    finally:
        run(['docker', 'rm', '-f', '-v', CONSUMER, LAB, POSTGRES], check=False)


if __name__ == '__main__':
    main()
