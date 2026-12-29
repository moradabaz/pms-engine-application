"""Restart an isolated single-node Kafka broker and replay retained history.

The demo broker and data are not stopped or modified. Broker and S3 are
emulated; local container restart is not a broker/host loss or backup test.
"""
import json
from pathlib import Path
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
BROKER=f'pms-broker-test-{TOKEN}'; PG=f'pms-broker-pg-{TOKEN}'
S3=f'pms-broker-s3-{TOKEN}'; WORKER=f'pms-broker-worker-{TOKEN}'
TOPIC=f'pms-broker-history-{TOKEN}'; NETWORK='pms-engine-application_default'
COMPOSE=['docker','compose','-f','compose.yml','-f','compose.cdc.yml','-f','compose.engine.yml','--profile','cdc','--profile','engine']
def run(args, *, data=None, check=True, timeout=90):
    return subprocess.run(args,cwd=ROOT,input=data,text=True,capture_output=True,check=check,timeout=timeout)
def wait(test,what,timeout=150):
    end=time.monotonic()+timeout; last=''
    while time.monotonic()<end:
        try:
            if test(): return
        except (ValueError,subprocess.SubprocessError) as exc: last=str(exc)
        time.sleep(2)
    logs=run(['docker','logs','--tail','30',WORKER],check=False)
    broker=run(['docker','logs','--tail','20',BROKER],check=False)
    raise RuntimeError(f'{what} timed out: {last}\n{logs.stdout}\n{logs.stderr}\nBROKER {broker.stdout}\n{broker.stderr}')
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
        env={'CLUSTER_ID':'MkU3OEVBNTcwNTJENDM2Qk','KAFKA_NODE_ID':'1',
             'KAFKA_PROCESS_ROLES':'broker,controller', 'KAFKA_CONTROLLER_QUORUM_VOTERS':f'1@{BROKER}:29093',
             'KAFKA_LISTENERS':'INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093',
             'KAFKA_ADVERTISED_LISTENERS':f'INTERNAL://{BROKER}:29092',
             'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
             'KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL','KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER',
             'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1',
             'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0',
             'KAFKA_HEAP_OPTS':'-Xms128m -Xmx384m'}
        cmd=['docker','run','-d','--name',BROKER,'--network',NETWORK,'--memory','768m']
        for k,v in env.items(): cmd += ['-e',f'{k}={v}']
        run(cmd+['confluentinc/cp-kafka:7.6.1'])
        def broker_ready():
            return run(['docker','exec',BROKER,'kafka-topics','--bootstrap-server','localhost:29092','--list'],check=False,timeout=12).returncode==0
        wait(broker_ready,'isolated Kafka startup')
        run(['docker','exec',BROKER,'kafka-topics','--bootstrap-server','localhost:29092','--create','--topic',TOPIC,'--partitions','1','--replication-factor','1'])
        run(['docker','run','-d','--name',PG,'--network',NETWORK,'--memory','384m','-e','POSTGRES_DB=pms','-e','POSTGRES_USER=pms','-e','POSTGRES_PASSWORD=local-test','postgres:16.9'])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'isolated PostgreSQL')
        run(['docker','exec',PG,'psql','-U','pms','-c','CREATE SCHEMA iceberg_catalog'])
        run(['docker','exec','-i',PG,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms'],data=(ROOT/'db/migrations/010_kafka_history_offsets.sql').read_text())
        run(['docker','run','-d','--name',S3,'--network',NETWORK,'--memory','640m','-e','SERVICES=s3','-e','AWS_DEFAULT_REGION=eu-west-1','localstack/localstack:3.4'])
        wait(lambda:run(['docker','exec',S3,'curl','-sf','http://localhost:4566/_localstack/init/ready'],check=False).returncode==0,'isolated S3')
        run(['docker','exec',S3,'awslocal','s3','mb','s3://pms-lakehouse','--region','eu-west-1'])
        run(['docker','run','-d','--restart','unless-stopped','--name',WORKER,'--network',NETWORK,'--memory','768m',
             '-e',f'PMS_KAFKA_BOOTSTRAP={BROKER}:29092','-e',f'PMS_PRICE_HISTORY_TOPIC={TOPIC}','-e','PMS_HISTORY_FLUSH_SECONDS=1',
             '-e',f'LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://{S3}:4566','-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             '-e',f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{PG}:5432/pms?options=-csearch_path%3Diceberg_catalog',
             'pms-platform-history:0.1','/app/.venv/bin/python','/app/pms-history/kafka_consumer.py'])
        wait(lambda:'History consumer ready' in run(['docker','logs',WORKER],check=False).stderr,'history worker')
        producer=("import sys; from kafka import KafkaProducer; p=KafkaProducer(bootstrap_servers=sys.argv[1]); "
                  "p.send(sys.argv[2],sys.stdin.read().encode()).get(timeout=15); p.flush()")
        def put(value):
            run(['docker','run','--rm','-i','--network',NETWORK,'pms-platform-history:0.1','/app/.venv/bin/python','-c',producer,f'{BROKER}:29092',TOPIC],data=json.dumps(value))
        def offset(value):
            r=run(['docker','exec',PG,'psql','-U','pms','-d','pms','-tAc','SELECT next_offset FROM iceberg_catalog.price_history_offsets'],check=False)
            return r.returncode==0 and r.stdout.strip()==str(value)
        put(item); wait(lambda:count()==1 and offset(1),'first decision')
        run(['docker','stop',WORKER])
        item['decision_id']=str(uuid.uuid4()); put(item)
        run(['docker','stop',BROKER])
        run(['docker','start',WORKER])
        time.sleep(3)
        run(['docker','start',BROKER]); wait(broker_ready,'Kafka restart')
        wait(lambda:count()==2 and offset(2),'retained event replay after Kafka restart',timeout=150)
        run(['docker','stop',WORKER,PG,BROKER])
        run(['docker','start',PG,BROKER])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'PostgreSQL restart')
        wait(broker_ready,'Kafka restart with PostgreSQL')
        run(['docker','start',WORKER])
        item['decision_id']=str(uuid.uuid4()); put(item)
        wait(lambda:count()==3 and offset(3),'joint service restart',timeout=150)
        print('OK: isolated Kafka restart replayed a pending event; Kafka, PostgreSQL and worker also restarted together with three rows and offset 3')
    finally:
        run(['docker','rm','-f','-v',WORKER,S3,PG,BROKER],check=False)
if __name__=='__main__': main()
