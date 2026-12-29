"""Failure-injection rehearsal using isolated S3, Postgres and Kafka topic.

Uses the running demo broker but only creates and deletes its own topic. No
real AWS writes. A test worker crashes after an Iceberg merge and before its
PostgreSQL checkpoint, then a normal worker replays it. Further tests isolate
its network and restart its database while events continue to be published.
"""
import json
import time
import uuid
from kafka_history_e2e import ROOT, PG, S3, WORKER, TOPIC, NETWORK, COMPOSE, run, wait, count


def main():
    producer = ("import sys; from kafka import KafkaProducer; "
                "p=KafkaProducer(bootstrap_servers='kafka:29092'); "
                "p.send(sys.argv[1],sys.stdin.read().encode()).get(timeout=15); p.flush()")
    def put(value):
        run(['docker', 'run', '--rm', '-i', '--network', NETWORK, 'pms-platform-history:0.1',
             '/app/.venv/bin/python', '-c', producer, TOPIC], data=json.dumps(value))
    base = ['docker', 'run', '-d', '--name', WORKER, '--network', NETWORK, '--memory', '768m',
            '-e', f'PMS_PRICE_HISTORY_TOPIC={TOPIC}', '-e', 'PMS_HISTORY_FLUSH_SECONDS=1', '-e', 'PMS_HISTORY_BATCH_SIZE=2',
            '-e', f'LAKEHOUSE_CONSUMER_S3_ENDPOINT_URL=http://{S3}:4566', '-e', 'AWS_ACCESS_KEY_ID=test', '-e', 'AWS_SECRET_ACCESS_KEY=test',
            '-e', f'PMS_ICEBERG_CATALOG_URL=postgresql+psycopg://pms:local-test@{PG}:5432/pms?options=-csearch_path%3Diceberg_catalog']
    try:
        source = ("import boto3,json; d=boto3.resource('dynamodb',endpoint_url='http://localstack:4566',"
                  "region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test'); "
                  "print(json.dumps(d.Table('price_decision').scan(Limit=1)['Items'][0],default=str))")
        item = json.loads(run(COMPOSE + ['exec','-T','api','python','-c',source]).stdout)
        run(COMPOSE + ['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--create','--topic',TOPIC,'--partitions','1','--replication-factor','1'])
        run(['docker','run','-d','--name',PG,'--network',NETWORK,'--memory','512m','-e','POSTGRES_DB=pms','-e','POSTGRES_USER=pms','-e','POSTGRES_PASSWORD=local-test','postgres:16.9'])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'isolated PostgreSQL')
        run(['docker','exec',PG,'psql','-U','pms','-c','CREATE SCHEMA iceberg_catalog'])
        run(['docker','exec','-i',PG,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms'],data=(ROOT/'db/migrations/010_kafka_history_offsets.sql').read_text())
        run(['docker','run','-d','--name',S3,'--network',NETWORK,'--memory','768m','-e','SERVICES=s3','-e','AWS_DEFAULT_REGION=eu-west-1','localstack/localstack:3.4'])
        wait(lambda:run(['docker','exec',S3,'curl','-sf','http://localhost:4566/_localstack/init/ready'],check=False).returncode==0,'isolated S3')
        run(['docker','exec',S3,'awslocal','s3','mb','s3://pms-lakehouse','--region','eu-west-1'])
        failpoint = ("import os,sys; sys.path.insert(0,'/app/pms-history'); import kafka_consumer as m; "
                     "m.save_progress=lambda *args: os._exit(99); m.main()")
        run(base + ['pms-platform-history:0.1','/app/.venv/bin/python','-c',failpoint])
        wait(lambda:'History consumer ready' in run(['docker','logs',WORKER],check=False).stderr,'failpoint worker')
        put(item)
        wait(lambda:run(['docker','inspect','--format','{{.State.ExitCode}}',WORKER],check=False).stdout.strip()=='99','crash after S3 merge')
        checkpoint = run(['docker','exec',PG,'psql','-U','pms','-d','pms','-tAc','SELECT count(*) FROM iceberg_catalog.price_history_offsets']).stdout.strip()
        assert checkpoint == '0', f'Checkpoint unexpectedly advanced: {checkpoint}'
        run(['docker','rm','-f',WORKER])
        run(base[:3] + ['--restart','unless-stopped'] + base[3:] + ['pms-platform-history:0.1','/app/.venv/bin/python','/app/pms-history/kafka_consumer.py'])
        wait(lambda: count()==1, 'replay of committed Iceberg row')
        def checkpoint_is(value):
            result = run(['docker','exec',PG,'psql','-U','pms','-d','pms','-tAc','SELECT next_offset FROM iceberg_catalog.price_history_offsets'],check=False)
            return result.returncode == 0 and result.stdout.strip() == str(value)
        wait(lambda: checkpoint_is(1), 'checkpoint after replay')
        run(['docker','network','disconnect',NETWORK,WORKER])
        item['decision_id']=str(uuid.uuid4()); put(item)
        time.sleep(3)
        run(['docker','network','connect',NETWORK,WORKER])
        wait(lambda:count()==2,'consumer network interruption and replay')
        run(['docker','restart',PG])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'PostgreSQL recovery')
        item['decision_id']=str(uuid.uuid4()); put(item)
        wait(lambda:count()==3,'database interruption and replay',timeout=120)
        run(['docker','network','disconnect',NETWORK,S3])
        item['decision_id']=str(uuid.uuid4()); put(item)
        time.sleep(3)
        run(['docker','network','connect',NETWORK,S3])
        wait(lambda:count()==4,'S3 interruption and replay',timeout=120)
        wait(lambda: checkpoint_is(4), 'final checkpoint')
        # Simulate Kafka retention removing an unconsumed event. Fail closed:
        # do not advance the old checkpoint or silently skip the lost record.
        run(['docker','update','--restart=no',WORKER])
        run(['docker','stop',WORKER])
        item['decision_id']=str(uuid.uuid4()); put(item)
        item['decision_id']=str(uuid.uuid4()); put(item)
        delete_path=f'/tmp/{TOPIC}-delete-records.json'
        delete_json=json.dumps({'partitions':[{'topic':TOPIC,'partition':0,'offset':5}],'version':1})
        run(['docker','exec','-i','pms-engine-application-kafka-1','sh','-c',f'cat > {delete_path}'],data=delete_json)
        run(['docker','exec','pms-engine-application-kafka-1','kafka-delete-records','--bootstrap-server','kafka:29092','--offset-json-file',delete_path])
        run(['docker','exec','pms-engine-application-kafka-1','rm','-f',delete_path])
        run(['docker','start',WORKER])
        wait(lambda:run(['docker','inspect','--format','{{.State.Status}}',WORKER],check=False).stdout.strip()=='exited','retention gap refusal')
        gaplogs=run(['docker','logs',WORKER],check=False)
        assert 'History gap' in gaplogs.stderr, gaplogs.stderr[-3000:]
        assert checkpoint_is(4), 'Checkpoint moved across a retention gap'
        print('OK: crash between S3 and checkpoint, consumer network loss, PostgreSQL and S3 outages, and retention-gap refusal')
    finally:
        run(['docker','rm','-f','-v',WORKER,S3,PG],check=False)
        run(COMPOSE+['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--delete','--topic',TOPIC],check=False)

if __name__=='__main__': main()
