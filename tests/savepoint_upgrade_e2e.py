"""Restore a real price-engine savepoint in an isolated Flink mini-cluster.

Reads demo input topics, but writes to a disposable Kafka history topic and a
separate DynamoDB. The demo checkpoint volume is mounted read-only. This is a
compatibility rehearsal, not proof of atomic multi-sink or host recovery.
"""
import argparse
import subprocess
import time
import uuid
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
TOKEN = uuid.uuid4().hex[:10]
LAB, JOB, TOPIC = (f'pms-restore-{name}-{TOKEN}' for name in ('lab','job','topic'))
NETWORK = 'pms-engine-application_default'
COMPOSE = ['docker','compose','-f','compose.yml','-f','compose.cdc.yml','-f','compose.engine.yml','--profile','cdc','--profile','engine']
def run(args, *, check=True, timeout=60):
    return subprocess.run(args,cwd=ROOT,text=True,capture_output=True,check=check,timeout=timeout)
def wait(predicate, description, timeout=150):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if predicate(): return
        status=run(['docker','inspect','--format','{{.State.Status}}',JOB],check=False)
        if status.returncode==0 and status.stdout.strip()=='exited': break
        time.sleep(2)
    log=run(['docker','exec',JOB,'sh','-c','tail -120 /opt/flink/log/*python*.log'],check=False)
    console=run(['docker','logs',JOB],check=False)
    raise RuntimeError(f'{description} failed or timed out\n{console.stdout}\n{console.stderr}\n{log.stdout}\n{log.stderr}')
def main():
    parser=argparse.ArgumentParser(); parser.add_argument('savepoint'); parser.add_argument('--image', default='pms-platform-flink-history:0.1'); parser.add_argument('--expect-history', action='store_true'); args=parser.parse_args()
    if not args.savepoint.startswith('file:/checkpoints/savepoints/savepoint-'):
        parser.error('Expected a local savepoint on the demo checkpoints volume')
    try:
        run(COMPOSE+['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--create','--topic',TOPIC,'--partitions','1','--replication-factor','1'])
        run(['docker','run','-d','--name',LAB,'--network',NETWORK,'--memory','640m','-e','SERVICES=dynamodb','-e','AWS_DEFAULT_REGION=eu-west-1','localstack/localstack:3.4'])
        wait(lambda:run(['docker','exec',LAB,'curl','-sf','http://localhost:4566/_localstack/init/ready'],check=False).returncode==0,'isolated DynamoDB startup')
        run(['docker','exec',LAB,'awslocal','dynamodb','create-table','--table-name','price_decision','--attribute-definitions','AttributeName=apartment_id,AttributeType=S','AttributeName=target_date,AttributeType=S','--key-schema','AttributeName=apartment_id,KeyType=HASH','AttributeName=target_date,KeyType=RANGE','--billing-mode','PAY_PER_REQUEST','--region','eu-west-1'])
        code='''import os
from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
from flink_jobs.job import build_job
from flink_jobs.settings import FlinkJobSettings
config=Configuration()
config.set_string('execution.savepoint.path', os.environ['PMS_TEST_SAVEPOINT'])
config.set_string('execution.savepoint.ignore-unclaimed-state', 'false')
env=StreamExecutionEnvironment.get_execution_environment(configuration=config)
env.add_jars('file:///opt/flink/lib/flink-sql-connector-kafka.jar')
build_job(env,FlinkJobSettings())
env.execute('isolated-savepoint-upgrade-test')
'''
        run(['docker','run','-d','--name',JOB,'--network',NETWORK,'--memory','1900m','-v','pms-engine-application_flink-checkpoints:/checkpoints:ro',
             '-e','JAVA_TOOL_OPTIONS=-Xmx768m','-e','FLINK_JOB_KAFKA_BOOTSTRAP_SERVERS=kafka:29092',
             '-e',f'FLINK_JOB_KAFKA_CONSUMER_GROUP_ID=pms-restore-{TOKEN}','-e',f'PMS_PRICE_HISTORY_TOPIC={TOPIC}',
             '-e',f'FLINK_JOB_DYNAMODB_ENDPOINT_URL=http://{LAB}:4566','-e','FLINK_JOB_CHECKPOINT_STORAGE_PATH=file:///tmp/checkpoints',
             '-e','FLINK_JOB_PARALLELISM=1','-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             '-e',f'PMS_TEST_SAVEPOINT={args.savepoint}',args.image,'python','-c',code])
        def restored():
            r=run(['docker','exec',JOB,'sh','-c',"grep -Ei 'restore|savepoint|RUNNING' /opt/flink/log/*python*.log | tail -50"],check=False)
            text=r.stdout.lower()
            return 'restore' in text and 'running' in text and 'error' not in text
        wait(restored,'restoration to running state')
        if args.expect_history:
            def written():
                result=run(COMPOSE+['exec','-T','kafka','kafka-get-offsets','--bootstrap-server','kafka:29092','--topic',TOPIC],check=False)
                return result.returncode == 0 and result.stdout.strip().endswith(':1') or (result.returncode == 0 and result.stdout.strip().rsplit(':',1)[-1].isdigit() and int(result.stdout.strip().rsplit(':',1)[-1]) > 1)
            wait(written,'restored job publishing decisions to Kafka')
            count=run(['docker','exec',LAB,'awslocal','dynamodb','scan','--table-name','price_decision','--select','COUNT','--region','eu-west-1','--query','Count','--output','text'])
            if int(count.stdout.strip()) == 0: raise RuntimeError('No decisions written to isolated DynamoDB')
        evidence=run(['docker','exec',JOB,'sh','-c',"grep -Ei 'restore|savepoint' /opt/flink/log/*python*.log | tail -12"],check=False)
        print(evidence.stdout)
        print('OK: selected engine started from the existing savepoint in an isolated cluster')
    finally:
        run(['docker','rm','-f','-v',JOB,LAB],check=False)
        run(COMPOSE+['exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:29092','--delete','--topic',TOPIC],check=False)
if __name__=='__main__': main()
