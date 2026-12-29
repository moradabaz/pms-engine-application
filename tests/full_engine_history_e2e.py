"""Disposable full engine -> Kafka -> Iceberg/S3 rehearsal.

Reads demo Kafka inputs without changing them. Writes only disposable Kafka
payment/history topics, a separate DynamoDB, S3 and PostgreSQL. Requires Docker,
the running demo, pms-platform-flink-history:0.1 and pms-platform-history:0.1.
The Flink job is stopped before the history worker is started to reduce memory.
"""
import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
TOKEN = uuid.uuid4().hex[:10]
LAB, PG, JOB, WORKER = [f'pms-full-{part}-{TOKEN}' for part in ('lab', 'pg', 'job', 'worker')]
HISTORY, PAYMENT = f'pms-full-history-{TOKEN}', f'pms-full-payment-{TOKEN}'
BUCKET = f'pms-full-history-{TOKEN}'
NETWORK = 'pms-engine-application_default'
COMPOSE = ['docker', 'compose', '-f', 'compose.yml', '-f', 'compose.cdc.yml', '-f', 'compose.engine.yml', '--profile', 'cdc', '--profile', 'engine']

def run(args, *, data=None, check=True, timeout=90):
    return subprocess.run(args, cwd=ROOT, input=data, text=True, capture_output=True, check=check, timeout=timeout)

def logs(name):
    result = run(['docker', 'logs', '--tail', '30', name], check=False)
    return result.stdout + result.stderr

def wait(test, description, timeout=120):
    end = time.monotonic() + timeout
    last = ''
    while time.monotonic() < end:
        try:
            if test(): return
        except (ValueError, KeyError, subprocess.SubprocessError) as exc:
            last = str(exc)
        time.sleep(2)
    raise RuntimeError(f'Timed out waiting for {description}: {last}\nJOB LOGS\n{logs(JOB)}\nWORKER LOGS\n{logs(WORKER)}')

def topic(action, name):
    args = COMPOSE + ['exec', '-T', 'kafka', 'kafka-topics', '--bootstrap-server', 'kafka:29092', f'--{action}', '--topic', name]
    if action == 'create': args += ['--partitions', '1', '--replication-factor', '1']
    return run(args, check=action == 'create')

def main():
    try:
        topic('create', HISTORY); topic('create', PAYMENT)
        run(['docker', 'run', '-d', '--name', LAB, '--network', NETWORK, '--memory', '640m',
             '-e', 'SERVICES=dynamodb,s3', '-e', 'AWS_DEFAULT_REGION=eu-west-1', 'localstack/localstack:3.4'])
        wait(lambda: run(['docker', 'exec', LAB, 'curl', '-sf', 'http://localhost:4566/_localstack/init/ready'], check=False, timeout=5).returncode == 0, 'isolated emulator')
        run(['docker', 'exec', LAB, 'awslocal', 'dynamodb', 'create-table', '--table-name', 'price_decision', '--attribute-definitions', 'AttributeName=apartment_id,AttributeType=S', 'AttributeName=target_date,AttributeType=S', '--key-schema', 'AttributeName=apartment_id,KeyType=HASH', 'AttributeName=target_date,KeyType=RANGE', '--billing-mode', 'PAY_PER_REQUEST', '--region', 'eu-west-1'])
        run(['docker', 'exec', LAB, 'awslocal', 's3', 'mb', f's3://{BUCKET}', '--region', 'eu-west-1'])
        code = '''from pyflink.datastream import StreamExecutionEnvironment
from flink_jobs.job import build_job
from flink_jobs.settings import FlinkJobSettings
env = StreamExecutionEnvironment.get_execution_environment()
env.add_jars('file:///opt/flink/lib/flink-sql-connector-kafka.jar')
build_job(env, FlinkJobSettings())
env.execute('isolated-full-price-engine-test')
'''
        run(['docker', 'run', '-d', '--name', JOB, '--network', NETWORK, '--memory', '1900m',
             '-e', 'JAVA_TOOL_OPTIONS=-Xmx768m', '-e', 'FLINK_JOB_KAFKA_BOOTSTRAP_SERVERS=kafka:29092',
             '-e', f'FLINK_JOB_KAFKA_CONSUMER_GROUP_ID=pms-full-{TOKEN}', '-e', f'FLINK_JOB_PAYMENT_EVENTS_TOPIC={PAYMENT}',
             '-e', f'PMS_PRICE_HISTORY_TOPIC={HISTORY}', '-e', f'FLINK_JOB_DYNAMODB_ENDPOINT_URL=http://{LAB}:4566',
             '-e', 'FLINK_JOB_CHECKPOINT_STORAGE_PATH=file:///tmp/checkpoints', '-e', 'FLINK_JOB_PARALLELISM=1',
             '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test',
             'pms-platform-flink-history:0.1', 'python', '-c', code])
        # Allow configuration broadcasts to settle before replaying payment
        # events; the upstream engine can drop events before config arrives.
        wait(lambda: run(['docker', 'exec', JOB, 'sh', '-c', "grep -q 'completed for source Source: pricing-strategies' /opt/flink/log/*python*.log"], check=False).returncode == 0, 'full Flink job checkpoint', timeout=150)
        time.sleep(20)
        replay = '''import sys
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
source, target = sys.argv[1:]
c=KafkaConsumer(bootstrap_servers='kafka:29092', group_id=None, enable_auto_commit=False)
tp=TopicPartition(source,0); c.assign([tp]); end=c.end_offsets([tp])[tp]; begin=c.beginning_offsets([tp])[tp]
c.seek(tp, max(begin,end-100)); p=KafkaProducer(bootstrap_servers='kafka:29092'); n=0
for records in c.poll(timeout_ms=10000, max_records=100).values():
    for record in records:
        if record.value: p.send(target, value=record.value, key=record.key); n+=1
p.flush(); print(n)
'''
        copied = int(run(['docker', 'run', '--rm', '--network', NETWORK, 'pms-platform-history:0.1', '/app/.venv/bin/python', '-c', replay, 'payment-events.v1', PAYMENT]).stdout.strip())
        if not copied: raise RuntimeError('No demo payment events available to replay')
        read = '''import json,sys
from kafka import KafkaConsumer
c=KafkaConsumer(sys.argv[1], bootstrap_servers='kafka:29092', auto_offset_reset='earliest', consumer_timeout_ms=3000, group_id=None)
print(next(iter(c)).value.decode())
'''
        event = None
        def get_event():
            nonlocal event
            result = run(['docker', 'run', '--rm', '--network', NETWORK, 'pms-platform-history:0.1', '/app/.venv/bin/python', '-c', read, HISTORY], check=False, timeout=20)
            if result.returncode == 0:
                event = json.loads(result.stdout); return True
            return False
        wait(get_event, 'price decision from the full engine', timeout=150)
        scan = run(['docker', 'exec', LAB, 'awslocal', 'dynamodb', 'scan', '--table-name', 'price_decision', '--region', 'eu-west-1', '--output', 'json'])
        items = json.loads(scan.stdout)['Items']
        if not items: raise RuntimeError('Engine published a decision but DynamoDB has no current prices')
        run(['docker', 'stop', '-t', '5', JOB], check=False)
        run(['docker', 'run', '-d', '--name', PG, '--network', NETWORK, '--memory', '256m', '-e', 'POSTGRES_DB=pms', '-e', 'POSTGRES_USER=pms', '-e', 'POSTGRES_PASSWORD=local-test', 'postgres:16.9'])
        wait(lambda: run(['docker', 'exec', PG, 'pg_isready', '-U', 'pms'], check=False).returncode == 0, 'isolated PostgreSQL')
        run(['docker', 'exec', PG, 'psql', '-U', 'pms', '-c', 'CREATE SCHEMA iceberg_catalog'])
        run(['docker', 'exec', '-i', PG, 'psql', '-v', 'ON_ERROR_STOP=1', '-U', 'pms', '-d', 'pms'], data=(ROOT/'db/migrations/010_kafka_history_offsets.sql').read_text())
        run(['docker', 'run', '-d', '--name', WORKER, '--network', NETWORK, '--memory', '768m', '-e', f'PMS_PRICE_HISTORY_TOPIC={HISTORY}', '-e', 'PMS_HISTORY_FLUSH_SECONDS=1', '-e', 'PMS_HISTORY_BATCH_SIZE=20',
             '-e', f'LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://{LAB}:4566', '-e', f'LAKEHOUSE_CONSUMER_ICEBERG_WAREHOUSE=s3://{BUCKET}/warehouse',
             '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test', '-e', f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{PG}:5432/pms?options=-csearch_path%3Diceberg_catalog',
             'pms-platform-history:0.1', '/app/.venv/bin/python', '/app/pms-history/kafka_consumer.py'])
        count_code = ("import sys; sys.path.insert(0,'/app/pms-history'); from lakehouse_consumer.settings import ConsumerSettings; from run_postgres_catalog import postgres_catalog; "
                      "s=ConsumerSettings(); t=postgres_catalog(s).load_table(s.iceberg_identifier).scan().to_arrow(); print(sys.argv[1] in t.column('decision_id').to_pylist())")
        def stored():
            result = run(['docker', 'exec', WORKER, '/app/.venv/bin/python', '-c', count_code, str(event['decision_id'])], check=False)
            return result.returncode == 0 and result.stdout.strip() == 'True'
        wait(stored, 'full engine decisions in Iceberg', timeout=120)
        print(f'OK: full price engine -> Kafka -> Iceberg/S3, and current prices in DynamoDB; replayed {copied} payment events')
    except subprocess.CalledProcessError as exc:
        print(exc.stdout); print(exc.stderr); print(logs(JOB)); print(logs(WORKER)); raise
    finally:
        run(['docker', 'rm', '-f', '-v', JOB, WORKER, PG, LAB], check=False)
        topic('delete', HISTORY); topic('delete', PAYMENT)

if __name__ == '__main__': main()
