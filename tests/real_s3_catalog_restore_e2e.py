"""Restore an isolated Iceberg catalog from PostgreSQL backup against real S3.

Uses a unique warehouse/recovery-tests/<token>/ prefix under the approved bucket
and an isolated Kafka topic and PostgreSQL instances. It does not touch the live
catalog or checkpoint. AWS sessions are passed via environment, not argv/logs.
The bucket is versioned; the test prefix is retained for explicit cleanup.
"""
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:12]
PG1=f'pms-s3-restore-pg1-{TOKEN}'; PG2=f'pms-s3-restore-pg2-{TOKEN}'
WORKER=f'pms-s3-restore-worker-{TOKEN}'; TOPIC=f'pms-s3-restore-{TOKEN}'
BUCKET='pms-demo-history-20261228105830889900000001'
PREFIX=f'warehouse/recovery-tests/{TOKEN}'
ROLE='arn:aws:iam::940596268510:role/pms-demo-history-writer'
NETWORK='pms-engine-application_default'
COMPOSE=['docker','compose','-f','compose.yml','-f','compose.cdc.yml','-f','compose.engine.yml','--profile','cdc','--profile','engine']

def run(args, *, data=None, check=True, timeout=90, env=None):
    return subprocess.run(args,cwd=ROOT,input=data,text=True,capture_output=True,check=check,timeout=timeout,env=env)

def wait(test, description, timeout=120):
    end=time.monotonic()+timeout; last=''
    while time.monotonic()<end:
        try:
            if test(): return
        except (subprocess.SubprocessError,ValueError) as exc: last=str(exc)
        time.sleep(2)
    logs=run(['docker','logs','--tail','30',WORKER],check=False)
    raise RuntimeError(f'{description} timed out: {last}\n{logs.stdout}\n{logs.stderr}')

def count():
    code=("import sys; sys.path.insert(0,'/app/pms-history'); from lakehouse_consumer.settings import ConsumerSettings; "
          "from run_postgres_catalog import postgres_catalog; s=ConsumerSettings(); "
          "print(postgres_catalog(s).load_table(s.iceberg_identifier).scan().to_arrow().num_rows)")
    return int(run(['docker','exec',WORKER,'/app/.venv/bin/python','-c',code]).stdout.strip())

def main():
    try:
        source=("import boto3,json; d=boto3.resource('dynamodb',endpoint_url='http://localstack:4566',"
                "region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test'); "
                "print(json.dumps(d.Table('price_decision').scan(Limit=1)['Items'][0],default=str))")
        item=json.loads(run(COMPOSE+['exec','-T','api','python','-c',source]).stdout)
        c=json.loads(run(['aws','--profile','personal','sts','assume-role','--role-arn',ROLE,'--role-session-name','pms-recovery-test','--duration-seconds','900','--output','json']).stdout)['Credentials']
        aws_env=os.environ.copy(); aws_env.update(AWS_ACCESS_KEY_ID=c['AccessKeyId'],AWS_SECRET_ACCESS_KEY=c['SecretAccessKey'],AWS_SESSION_TOKEN=c['SessionToken'])
        run(COMPOSE+['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--create','--topic',TOPIC,'--partitions','1','--replication-factor','1'])
        def pg_start(name):
            run(['docker','run','-d','--name',name,'--network',NETWORK,'--memory','384m','-e','POSTGRES_DB=pms','-e','POSTGRES_USER=pms','-e','POSTGRES_PASSWORD=local-test','postgres:16.9'])
            wait(lambda:run(['docker','exec',name,'pg_isready','-U','pms'],check=False).returncode==0,name)
        pg_start(PG1)
        run(['docker','exec',PG1,'psql','-U','pms','-c','CREATE SCHEMA iceberg_catalog'])
        run(['docker','exec','-i',PG1,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms'],data=(ROOT/'db/migrations/010_kafka_history_offsets.sql').read_text())
        def start_worker(pg):
            run(['docker','run','-d','--name',WORKER,'--network',NETWORK,'--memory','768m',
                 '-e',f'PMS_PRICE_HISTORY_TOPIC={TOPIC}','-e','PMS_HISTORY_FLUSH_SECONDS=1',
                 '-e',f'LAKEHOUSE_CONSUMER_ICEBERG_WAREHOUSE=s3://{BUCKET}/{PREFIX}',
                 '-e','LAKEHOUSE_CONSUMER_AWS_REGION=eu-west-1','-e','AWS_ACCESS_KEY_ID','-e','AWS_SECRET_ACCESS_KEY','-e','AWS_SESSION_TOKEN',
                 '-e',f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{pg}:5432/pms?options=-csearch_path%3Diceberg_catalog',
                 'pms-platform-history:0.2','/app/.venv/bin/python','/app/pms-history/kafka_consumer.py'],env=aws_env)
            wait(lambda:'History consumer ready' in run(['docker','logs',WORKER],check=False).stderr,'history worker')
        def checkpoint_is(pg, value):
            result=run(['docker','exec',pg,'psql','-U','pms','-d','pms','-tAc','SELECT next_offset FROM iceberg_catalog.price_history_offsets'],check=False)
            return result.returncode==0 and result.stdout.strip()==str(value)
        producer=("import sys; from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers='kafka:29092'); "
                  "p.send(sys.argv[1],sys.stdin.read().encode()).get(timeout=15); p.flush()")
        def put(value):
            run(['docker','run','--rm','-i','--network',NETWORK,'pms-platform-history:0.2','/app/.venv/bin/python','-c',producer,TOPIC],data=json.dumps(value))
        start_worker(PG1); put(item)
        wait(lambda:count()==1 and checkpoint_is(PG1,1),'initial S3 decision and checkpoint')
        run(['docker','stop',WORKER])
        dump=run(['docker','exec',PG1,'pg_dump','-U','pms','-d','pms','--schema=iceberg_catalog','--no-owner','--no-acl']).stdout
        if not dump: raise RuntimeError('Empty PostgreSQL backup')
        pg_start(PG2)
        run(['docker','exec','-i',PG2,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms'],data=dump)
        run(['docker','rm','-f',WORKER])
        start_worker(PG2)
        wait(lambda:count()==1 and checkpoint_is(PG2,1),'restored S3 row and checkpoint')
        item['decision_id']=str(uuid.uuid4()); put(item)
        wait(lambda:count()==2 and checkpoint_is(PG2,2),'post-restore S3 decision and checkpoint')
        print(f'OK: isolated PostgreSQL catalog backup restored against real S3; 2 decisions, offset 2; retained test prefix s3://{BUCKET}/{PREFIX}/')
    except subprocess.CalledProcessError as exc:
        print('A command failed:', exc.args[0], file=__import__('sys').stderr)
        if exc.stderr: print(exc.stderr[-2000:], file=__import__('sys').stderr)
        raise
    finally:
        run(['docker','rm','-f','-v',WORKER,PG1,PG2],check=False)
        run(COMPOSE+['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--delete','--topic',TOPIC],check=False)

if __name__=='__main__': main()
