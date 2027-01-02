"""Exercise Kafka -> Iceberg with isolated S3/Postgres and a disposable topic."""
import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
TOKEN = uuid.uuid4().hex[:10]
PG = f'pms-kafka-test-pg-{TOKEN}'
S3 = f'pms-kafka-test-s3-{TOKEN}'
WORKER = f'pms-kafka-test-worker-{TOKEN}'
TOPIC = f'pms-kafka-history-test-{TOKEN}'
NETWORK = 'pms-engine-application_default'
COMPOSE = ['docker', 'compose', '-f', 'compose.yml', '-f', 'compose.cdc.yml', '-f', 'compose.engine.yml', '--profile', 'cdc', '--profile', 'engine']

def run(args, *, data=None, check=True, timeout=60):
    return subprocess.run(args, cwd=ROOT, input=data, text=True, capture_output=True, check=check, timeout=timeout)

def wait(test, description, timeout=90):
    end = time.monotonic() + timeout
    last = ''
    while time.monotonic() < end:
        try:
            if test(): return
        except (subprocess.SubprocessError, ValueError) as exc:
            last = str(exc)
        time.sleep(1)
    logs = run(['docker', 'logs', WORKER], check=False)
    raise RuntimeError(f'Timed out waiting for {description}: {last}\n{logs.stdout}\n{logs.stderr}')

def count():
    code = ("import sys; sys.path.insert(0,'/app/pms-history'); "
            "from lakehouse_consumer.settings import ConsumerSettings; "
            "from run_postgres_catalog import postgres_catalog; s=ConsumerSettings(); "
            "print(postgres_catalog(s).load_table(s.iceberg_identifier).scan().to_arrow().num_rows)")
    return int(run(['docker', 'exec', WORKER, '/app/.venv/bin/python', '-c', code]).stdout.strip())

def main():
    try:
        source = ("import boto3,json; d=boto3.resource('dynamodb',endpoint_url='http://localstack:4566',"
                  "region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test'); "
                  "items=d.Table('price_decision').scan(Limit=1)['Items']; "
                  "assert items; print(json.dumps(items[0],default=str))")
        item = json.loads(run(COMPOSE + ['exec', '-T', 'api', 'python', '-c', source]).stdout)
        run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-topics', '--bootstrap-server', 'kafka:29092', '--create', '--topic', TOPIC, '--partitions', '1', '--replication-factor', '1'])
        run(['docker', 'run', '-d', '--name', PG, '--network', NETWORK, '--memory', '512m', '-e', 'POSTGRES_DB=pms', '-e', 'POSTGRES_USER=pms', '-e', 'POSTGRES_PASSWORD=local-test', 'postgres:16.9'])
        wait(lambda: run(['docker', 'exec', PG, 'pg_isready', '-U', 'pms'], check=False).returncode == 0, 'isolated PostgreSQL')
        run(['docker', 'exec', PG, 'psql', '-U', 'pms', '-c', 'CREATE SCHEMA iceberg_catalog'])
        migration = (ROOT / 'db/migrations/010_kafka_history_offsets.sql').read_text()
        run(['docker', 'exec', '-i', PG, 'psql', '-v', 'ON_ERROR_STOP=1', '-U', 'pms', '-d', 'pms'], data=migration)
        run(['docker', 'run', '-d', '--name', S3, '--network', NETWORK, '--memory', '768m', '-e', 'SERVICES=s3', '-e', 'AWS_DEFAULT_REGION=eu-west-1', 'localstack/localstack:3.4'])
        wait(lambda: run(['docker', 'exec', S3, 'curl', '-sf', 'http://localhost:4566/_localstack/init/ready'], check=False).returncode == 0, 'isolated S3')
        run(['docker', 'exec', S3, 'awslocal', 's3', 'mb', 's3://pms-lakehouse', '--region', 'eu-west-1'])
        run(['docker', 'run', '-d', '--name', WORKER, '--network', NETWORK, '--memory', '768m',
             '-e', f'PMS_PRICE_HISTORY_TOPIC={TOPIC}', '-e', 'PMS_HISTORY_FLUSH_SECONDS=1', '-e', 'PMS_HISTORY_BATCH_SIZE=2',
             '-e', f'LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://{S3}:4566', '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test',
             '-e', f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{PG}:5432/pms?options=-csearch_path%3Diceberg_catalog',
             'pms-platform-history:0.2', '/app/.venv/bin/python', '/app/pms-history/kafka_consumer.py'])
        wait(lambda: 'History consumer ready' in run(['docker', 'logs', WORKER], check=False).stderr, 'Kafka consumer')
        producer = ("import sys,json; from kafka import KafkaProducer; "
                    "p=KafkaProducer(bootstrap_servers='kafka:29092'); "
                    "p.send(sys.argv[1],sys.stdin.read().encode()).get(timeout=15); p.flush()")
        def put(value):
            run(['docker', 'exec', '-i', WORKER, '/app/.venv/bin/python', '-c', producer, TOPIC], data=json.dumps(value))
        put(item)
        wait(lambda: count() == 1, 'first decision')
        put(item)
        item['decision_id'] = str(uuid.uuid4())
        put(item)
        wait(lambda: count() == 2, 'duplicate replay and second decision')
        run(['docker', 'restart', WORKER])
        item['decision_id'] = str(uuid.uuid4())
        put(item)
        wait(lambda: count() == 3, 'worker restart')
        run(['docker', 'stop', WORKER])
        run(['docker', 'restart', PG])
        wait(lambda: run(['docker', 'exec', PG, 'pg_isready', '-U', 'pms'], check=False).returncode == 0, 'PostgreSQL restart')
        run(['docker', 'start', WORKER])
        item['decision_id'] = str(uuid.uuid4())
        put(item)
        wait(lambda: count() == 4, 'catalog restart')
        offset = run(['docker', 'exec', PG, 'psql', '-U', 'pms', '-d', 'pms', '-tAc', 'SELECT next_offset FROM iceberg_catalog.price_history_offsets']).stdout.strip()
        assert offset == '5', offset
        print('OK: Kafka -> Iceberg/S3, replay, worker and PostgreSQL restart; offset=5')
    finally:
        run(['docker', 'rm', '-f', '-v', WORKER, S3, PG], check=False)
        run(COMPOSE + ['exec', '-T', 'kafka', 'kafka-topics', '--bootstrap-server', 'kafka:29092', '--delete', '--topic', TOPIC], check=False)

if __name__ == '__main__': main()
