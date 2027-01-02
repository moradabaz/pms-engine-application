"""Continue the isolated CDC recovery rehearsal through engine, UI and history.

Uses the caller's isolated PostgreSQL/Kafka. LocalStack is the running emulator,
but every table and bucket created here has a unique test-only name and is
removed. To fit the local Docker memory limit, Connect is stopped after snapshot
and event validation; the price job is stopped after generating prices before
the test history worker starts. The live stack and real S3 data are untouched.
"""
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
from zoneinfo import ZoneInfo
ROOT=Path(__file__).resolve().parents[1]
LOCALSTACK='pms-engine-application-localstack-1'
LIVE_WORKER='pms-engine-application-lakehouse-consumer-1'

def run(args, *, data=None, check=True, timeout=90, env=None):
    return subprocess.run(args,cwd=ROOT,input=data,text=True,capture_output=True,check=check,timeout=timeout,env=env)

def wait(test,what,job=None,timeout=180):
    end=time.monotonic()+timeout; last=''
    while time.monotonic()<end:
        try:
            if test(): return
        except (ValueError, KeyError, subprocess.SubprocessError) as e: last=str(e)
        if job:
            state=run(['docker','inspect','--format','{{.State.Status}}',job],check=False)
            if state.returncode==0 and state.stdout.strip()=='exited': break
        time.sleep(2)
    logs=run(['docker','logs','--tail','40',job],check=False) if job else None
    details=(logs.stdout+'\n'+logs.stderr) if logs else ''
    raise RuntimeError(f'{what} failed or timed out: {last}\n{details}')

def run_remaining(pg,broker,connect,token,network):
    name=f'pms-restore-test-{token}'
    table=name; bucket=name; staged=f'{name}-payment'; history=f'{name}-history'
    engine=f'{name}-engine'; market=f'{name}-market'; api=f'{name}-api'; worker=f'{name}-history-worker'
    if not name.startswith('pms-restore-test-'): raise ValueError('Unsafe test resource name')
    def topic(value):
        run(['docker','exec',broker,'kafka-topics','--bootstrap-server','localhost:29092','--create','--if-not-exists','--topic',value,'--partitions','1','--replication-factor','1'])
    try:
        # Verify the restored production catalog can still read its existing S3
        # objects before using a separate test catalog for any new writes.
        catalog=f'postgresql+psycopg://pms:restore-test@{pg}:5432/pms?options=-csearch_path%3Diceberg_catalog'
        code=("import sys; sys.path.insert(0,'/app/pms-history'); from lakehouse_consumer.settings import ConsumerSettings; "
              "from run_postgres_catalog import postgres_catalog; s=ConsumerSettings(); "
              "print(postgres_catalog(s).load_table(s.iceberg_identifier).scan(limit=1).to_arrow().num_rows)")
        check=run(['docker','exec','-e',f'PMS_ICEBERG_CATALOG_URL={catalog}',LIVE_WORKER,'/app/.venv/bin/python','-c',code])
        if check.stdout.strip()!='1': raise RuntimeError('Restored catalog did not read historical data from real S3')
        print('OK: restored catalog can read the existing real-S3 history',flush=True)
        run(['docker','stop',connect])
        topics=(staged,history,'market-price-bridge.v1','booking-events.v1',
                'apartment-market-segments.v1','pricing-strategies.v1','owner-contracts.v1',
                'manual-overrides.v1','cost-definitions.v1','cost-allocation-rules.v1',
                'company-cost-occurrences.v1')
        for t in topics: topic(t)
        run(['docker','exec',LOCALSTACK,'awslocal','dynamodb','create-table','--table-name',table,
             '--attribute-definitions','AttributeName=apartment_id,AttributeType=S','AttributeName=target_date,AttributeType=S',
             '--key-schema','AttributeName=apartment_id,KeyType=HASH','AttributeName=target_date,KeyType=RANGE',
             '--billing-mode','PAY_PER_REQUEST','--region','eu-west-1'])
        run(['docker','exec',LOCALSTACK,'awslocal','s3','mb',f's3://{bucket}','--region','eu-west-1'])
        engine_code='''from pyflink.datastream import StreamExecutionEnvironment
from flink_jobs.job import build_job
from flink_jobs.settings import FlinkJobSettings
env=StreamExecutionEnvironment.get_execution_environment()
env.add_jars('file:///opt/flink/lib/flink-sql-connector-kafka.jar')
build_job(env,FlinkJobSettings())
env.execute('isolated-full-platform-recovery-test')
'''
        run(['docker','run','-d','--name',engine,'--network',network,'--memory','1700m',
             '-e','JAVA_TOOL_OPTIONS=-Xmx640m','-e',f'FLINK_JOB_KAFKA_BOOTSTRAP_SERVERS={broker}:29092',
             '-e',f'FLINK_JOB_KAFKA_CONSUMER_GROUP_ID={name}','-e',f'FLINK_JOB_PAYMENT_EVENTS_TOPIC={staged}',
             '-e',f'PMS_PRICE_HISTORY_TOPIC={history}','-e','FLINK_JOB_DYNAMODB_ENDPOINT_URL=http://localstack:4566',
             '-e',f'FLINK_JOB_DYNAMODB_TABLE_NAME={table}','-e','FLINK_JOB_CHECKPOINT_STORAGE_PATH=file:///tmp/checkpoints',
             '-e','FLINK_JOB_CHECKPOINT_INTERVAL_MS=10000','-e','FLINK_JOB_PARALLELISM=1',
             '-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             'pms-platform-flink-history:0.1','python','-c',engine_code])
        def checkpoint():
            c=run(['docker','exec',engine,'sh','-c',"grep -q 'completed for source Source: pricing-strategies' /opt/flink/log/*python*.log"],check=False)
            return c.returncode==0
        wait(checkpoint,'recovered pricing job configuration checkpoint',engine)
        replay='''from kafka import KafkaConsumer,KafkaProducer,TopicPartition
import sys
bootstrap,source,target=sys.argv[1:]
c=KafkaConsumer(bootstrap_servers=bootstrap,group_id=None,enable_auto_commit=False)
tp=TopicPartition(source,0); c.assign([tp]); start=c.beginning_offsets([tp])[tp]; end=c.end_offsets([tp])[tp]; c.seek(tp,start)
p=KafkaProducer(bootstrap_servers=bootstrap); count=0
while c.position(tp)<end:
    for batch in c.poll(timeout_ms=5000,max_records=100).values():
        for record in batch:
            if record.offset>=end: break
            if record.value: p.send(target,key=record.key,value=record.value); count+=1
p.flush(); print(count)
'''
        replayed=run(['docker','run','--rm','--network',network,'pms-platform-history:0.2','/app/.venv/bin/python','-c',replay,f'{broker}:29092','payment-events.v1',staged])
        if int(replayed.stdout.strip())<30: raise RuntimeError('Not all expected payment records were replayed')
        time.sleep(8)
        run(['docker','run','-d','--name',market,'--network',network,'--memory','256m',
             '-e','PYTHONPATH=/app/libs/shared-schemas/src:/app/services/market-ingestor/src',
             '-e',f'KAFKA_BOOTSTRAP={broker}:29092','-v',f'{ROOT}/scripts/demo_market_to_kafka.py:/scripts/demo_market_to_kafka.py:ro',
             'infra-kinesis-kafka-bridge:latest','/app/.venv/bin/python','/scripts/demo_market_to_kafka.py'])
        run(['docker','run','-d','--name',api,'--network',network,'--memory','256m','-p','127.0.0.1::8000',
             '-e',f'DATABASE_URL=postgresql://pms:restore-test@{pg}:5432/pms',
             '-e','PMS_DYNAMODB_ENDPOINT=http://localstack:4566','-e',f'PMS_PRICE_TABLE={table}',
             '-e','AWS_DEFAULT_REGION=eu-west-1','-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             'pms-platform-api-recovery-test:local','uvicorn','app.main:app','--host','0.0.0.0','--port','8000'])
        port=run(['docker','port',api,'8000/tcp']).stdout.strip().rsplit(':',1)[-1]
        date=datetime.now(ZoneInfo('Europe/Madrid')).date().isoformat()
        code='''import json,sys,urllib.request
u=f'http://127.0.0.1:8000/api/calendar?property_manager_id={sys.argv[1]}&start={sys.argv[2]}&nights=1&offset={sys.argv[3]}'
with urllib.request.urlopen(u,timeout=5) as r: d=json.load(r)
print(json.dumps({'apartments':len(d['apartments']),'prices':len(d['prices'])}))
'''
        def ready_prices():
            for portfolio,offset,expected in [(1,0,10),(1,10,5),(2,0,10),(2,10,5)]:
                out=run(['docker','exec',api,'python','-c',code,str(portfolio),date,str(offset)],check=False)
                if out.returncode: return False
                val=json.loads(out.stdout)
                if val['apartments']!=expected or val['prices']!=expected: return False
            return True
        wait(ready_prices,'all 30 recovered current prices through API',engine,timeout=200)
        print('OK: 30 prices regenerated from restored CDC snapshot and returned by isolated API',flush=True)
        env=os.environ.copy(); env['PMS_TEST_URL']=f'http://127.0.0.1:{port}/'
        ui=run(['node','tests/ui_today.cjs'],env=env,timeout=40)
        print(ui.stdout.strip(),flush=True)
        read='''from kafka import KafkaConsumer
import json,sys
c=KafkaConsumer(sys.argv[2],bootstrap_servers=sys.argv[1],auto_offset_reset='earliest',consumer_timeout_ms=5000,group_id=None)
print(json.loads(next(iter(c)).value)['decision_id'])
'''
        decision=run(['docker','run','--rm','--network',network,'pms-platform-history:0.2','/app/.venv/bin/python','-c',read,f'{broker}:29092',history]).stdout.strip()
        run(['docker','stop',market,engine])
        run(['docker','exec',pg,'createdb','-U','pms','pms_history_recovery'])
        run(['docker','exec',pg,'psql','-U','pms','-d','pms_history_recovery','-c','CREATE SCHEMA iceberg_catalog'])
        migration=(ROOT/'db/migrations/010_kafka_history_offsets.sql').read_text()
        run(['docker','exec','-i',pg,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms_history_recovery'],data=migration)
        recovery_catalog=f'postgresql+psycopg://pms:restore-test@{pg}:5432/pms_history_recovery?options=-csearch_path%3Diceberg_catalog'
        run(['docker','run','-d','--name',worker,'--network',network,'--memory','512m',
             '-e',f'PMS_KAFKA_BOOTSTRAP={broker}:29092','-e',f'PMS_PRICE_HISTORY_TOPIC={history}',
             '-e','PMS_HISTORY_FLUSH_SECONDS=1','-e','PMS_HISTORY_BATCH_SIZE=20',
             '-e','LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://localstack:4566',
             '-e',f'LAKEHOUSE_CONSUMER_ICEBERG_WAREHOUSE=s3://{bucket}/warehouse',
             '-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             '-e',f'PMS_ICEBERG_CATALOG_URL={recovery_catalog}',
             'pms-platform-history:0.2','/app/.venv/bin/python','/app/pms-history/kafka_consumer.py'])
        lookup=("import sys; sys.path.insert(0,'/app/pms-history'); from lakehouse_consumer.settings import ConsumerSettings; "
                "from run_postgres_catalog import postgres_catalog; s=ConsumerSettings(); "
                "a=postgres_catalog(s).load_table(s.iceberg_identifier).scan().to_arrow(); print(sys.argv[1] in a.column('decision_id').to_pylist())")
        def stored():
            r=run(['docker','exec',worker,'/app/.venv/bin/python','-c',lookup,decision],check=False)
            return r.returncode==0 and r.stdout.strip()=='True'
        wait(stored,'regenerated decision in isolated Iceberg',worker,timeout=150)
        print('OK: regenerated decision reached isolated Kafka and Iceberg; previous real-S3 history also read from restored catalog',flush=True)
    finally:
        run(['docker','rm','-f','-v',worker,api,market,engine],check=False)
        run(['docker','exec',LOCALSTACK,'awslocal','dynamodb','delete-table','--table-name',table,'--region','eu-west-1'],check=False)
        run(['docker','exec',LOCALSTACK,'awslocal','s3','rb',f's3://{bucket}','--force','--region','eu-west-1'],check=False)
