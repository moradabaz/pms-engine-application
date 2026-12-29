"""Restore a verified demo backup and rebuild CDC into an isolated Kafka.

Uses a fresh PostgreSQL, KRaft broker and Kafka Connect. The existing history
worker only downloads a backup and manifest from real S3. All database writes,
Kafka topics and connector state in this rehearsal are disposable.
"""
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
PG=f'pms-cdc-restore-pg-{TOKEN}'; BROKER=f'pms-cdc-restore-kafka-{TOKEN}'
CONNECT=f'pms-cdc-restore-connect-{TOKEN}'; NAME=f'pms-restore-{TOKEN}'
NETWORK='pms-engine-application_default'; WORKER='pms-engine-application-lakehouse-consumer-1'
BUCKET='pms-demo-history-20261228105830889900000001'; PREFIX='warehouse/backups/postgres/'
def run(args, *, data=None, check=True, timeout=90, text=True):
    return subprocess.run(args,cwd=ROOT,input=data,text=text,capture_output=True,check=check,timeout=timeout)
def wait(test,what,timeout=180):
    end=time.monotonic()+timeout; last=''
    while time.monotonic()<end:
        try:
            if test(): return
        except (ValueError, KeyError, subprocess.SubprocessError) as exc: last=str(exc)
        time.sleep(2)
    logs=run(['docker','logs','--tail','50',CONNECT],check=False)
    raise RuntimeError(f'{what} timed out: {last}\n{logs.stdout}\n{logs.stderr}')
def request(path, method='GET', payload=None, check=True):
    code='''import json,sys,urllib.request
u='http://'+sys.argv[1]+':8083'+sys.argv[2]
data=None if sys.argv[3]=='GET' else sys.stdin.buffer.read()
r=urllib.request.Request(u,data=data,method=sys.argv[3],headers={'Content-Type':'application/json'})
with urllib.request.urlopen(r,timeout=5) as response: print(response.read().decode())
'''
    return run(['docker','exec','-i','pms-engine-application-api-1','python','-c',code,CONNECT,path,method],data=json.dumps(payload) if payload is not None else '',check=check,timeout=10)
def main():
    try:
        get='''import boto3,hashlib,json,sys
b=sys.argv[1]; p=sys.argv[2]; c=boto3.client('s3',region_name='eu-west-1')
items=[]
for page in c.get_paginator('list_objects_v2').paginate(Bucket=b,Prefix=p):
    items.extend(x for x in page.get('Contents',[]) if x['Key'].endswith('.verified.json'))
assert items,'No verified backup'
m=json.loads(c.get_object(Bucket=b,Key=max(items,key=lambda x:x['LastModified'])['Key'])['Body'].read())
assert m['bucket']==b and m['key'].startswith(p)
data=c.get_object(Bucket=b,Key=m['key'])['Body'].read()
assert hashlib.sha256(data).hexdigest()==m['sha256']
sys.stdout.buffer.write(data)
'''
        dump=run(['docker','exec',WORKER,'/app/.venv/bin/python','-c',get,BUCKET,PREFIX],text=False).stdout
        if len(dump)<1000: raise RuntimeError('Empty backup')
        run(['docker','run','-d','--name',PG,'--network',NETWORK,'--memory','384m',
             '-e','POSTGRES_DB=pms','-e','POSTGRES_USER=pms','-e','POSTGRES_PASSWORD=restore-test',
             'postgres:16.9','postgres','-c','wal_level=logical'])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'isolated PostgreSQL')
        run(['docker','exec','-i',PG,'pg_restore','--exit-on-error','--no-owner','--no-acl','-U','pms','-d','pms'],data=dump,text=False)
        settings={'CLUSTER_ID':'MkU3OEVBNTcwNTJENDM2Qk','KAFKA_NODE_ID':'1',
                  'KAFKA_PROCESS_ROLES':'broker,controller','KAFKA_CONTROLLER_QUORUM_VOTERS':f'1@{BROKER}:29093',
                  'KAFKA_LISTENERS':'INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093',
                  'KAFKA_ADVERTISED_LISTENERS':f'INTERNAL://{BROKER}:29092',
                  'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
                  'KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL','KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER',
                  'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1',
                  'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0',
                  'KAFKA_HEAP_OPTS':'-Xms128m -Xmx384m'}
        command=['docker','run','-d','--name',BROKER,'--network',NETWORK,'--memory','768m']
        for k,v in settings.items(): command += ['-e',f'{k}={v}']
        run(command+['confluentinc/cp-kafka:7.6.1'])
        wait(lambda:run(['docker','exec',BROKER,'kafka-topics','--bootstrap-server','localhost:29092','--list'],check=False,timeout=12).returncode==0,'isolated Kafka')
        env={'BOOTSTRAP_SERVERS':f'{BROKER}:29092','GROUP_ID':f'connect-{TOKEN}',
             'CONFIG_STORAGE_TOPIC':f'config-{TOKEN}','OFFSET_STORAGE_TOPIC':f'offset-{TOKEN}',
             'STATUS_STORAGE_TOPIC':f'status-{TOKEN}','CONFIG_STORAGE_REPLICATION_FACTOR':'1',
             'OFFSET_STORAGE_REPLICATION_FACTOR':'1','STATUS_STORAGE_REPLICATION_FACTOR':'1',
             'KEY_CONVERTER':'org.apache.kafka.connect.json.JsonConverter',
             'VALUE_CONVERTER':'org.apache.kafka.connect.json.JsonConverter',
             'REST_ADVERTISED_HOST_NAME':CONNECT,'KAFKA_HEAP_OPTS':'-Xms128m -Xmx384m'}
        command=['docker','run','-d','--name',CONNECT,'--network',NETWORK,'--memory','768m']
        for k,v in env.items(): command += ['-e',f'{k}={v}']
        run(command+['pms-engine-application-kafka-connect:latest'])
        wait(lambda:request('/connectors',check=False).returncode==0,'isolated Kafka Connect')
        config=json.loads((ROOT/'infra/connect/connector.json').read_text())
        config.update({'database.hostname':PG,'database.password':'restore-test',
                       'slot.name':f'restore_{TOKEN}','publication.name':f'restore_{TOKEN}'})
        request(f'/connectors/{NAME}/config','PUT',config)
        def running():
            r=request(f'/connectors/{NAME}/status',check=False)
            if r.returncode: return False
            s=json.loads(r.stdout)
            if s['connector']['state']=='FAILED' or any(t['state']=='FAILED' for t in s.get('tasks',[])):
                raise RuntimeError('Connector failed: '+json.dumps(s))
            return s['connector']['state']=='RUNNING' and s.get('tasks') and all(t['state']=='RUNNING' for t in s['tasks'])
        wait(running,'restored connector')
        def end(topic):
            r=run(['docker','exec',BROKER,'kafka-get-offsets','--bootstrap-server','localhost:29092','--topic',topic],check=False)
            if r.returncode or not r.stdout.strip(): return 0
            try: return sum(int(line.rsplit(':',1)[-1]) for line in r.stdout.strip().splitlines())
            except ValueError: return 0
        for topic in ['apartment-market-segments.v1','pricing-strategies.v1','payment-events.v1','booking-events.v1']:
            wait(lambda:end(topic)>0,f'CDC snapshot for {topic}')
        rid=str(uuid.uuid4()); start=date.today()+timedelta(days=200000); stop=start+timedelta(days=2)
        sql=("INSERT INTO pms.reservation(reservation_id,property_manager_id,apartment_id,check_in,check_out,channel,guests,revenue_eur,status) "
             f"VALUES ('{rid}',1,'APT-001','{start}','{stop}','direct',2,280,'confirmed'); "
             f"UPDATE pms.reservation SET status='cancelled',version=version+1,updated_at=now() WHERE reservation_id='{rid}';")
        run(['docker','exec',PG,'psql','-v','ON_ERROR_STOP=1','-U','pms','-d','pms','-c',sql])
        check='''from kafka import KafkaConsumer
import json,sys
c=KafkaConsumer(sys.argv[2],bootstrap_servers=sys.argv[1],auto_offset_reset='earliest',consumer_timeout_ms=5000,group_id=None)
events=[json.loads(r.value) for r in c if r.value]
print(json.dumps([e['status'] for e in events if e.get('booking_id')==sys.argv[3]]))
'''
        def captured():
            r=run(['docker','run','--rm','--network',NETWORK,'pms-platform-history:0.1','/app/.venv/bin/python','-c',check,f'{BROKER}:29092','booking-events.v1',rid],check=False,timeout=20)
            return r.returncode==0 and json.loads(r.stdout)==['confirmed','cancelled']
        wait(captured,'post-restore booking creation and cancellation')
        print('OK: restored real PostgreSQL backup to isolated fresh Kafka/Debezium; configuration snapshot and new reservation events verified', flush=True)
        if os.getenv('PMS_RECOVERY_FULL') == '1':
            from full_platform_restore_steps import run_remaining
            run_remaining(PG, BROKER, CONNECT, TOKEN, NETWORK)
    except subprocess.CalledProcessError as e:
        if e.stderr: print(e.stderr[-2000:] if isinstance(e.stderr,str) else e.stderr[-2000:].decode(errors='replace'))
        raise
    finally:
        run(['docker','rm','-f','-v',CONNECT,BROKER,PG],check=False)
if __name__=='__main__': main()
