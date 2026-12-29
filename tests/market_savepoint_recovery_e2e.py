"""Restore the market-metrics job into isolated DynamoDB from a savepoint.

Reads existing synthetic Kafka input, uses a distinct consumer group and never
writes into the live DynamoDB. The savepoint volume is mounted read-only.
"""
import argparse
from pathlib import Path
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
LAB=f'pms-market-restore-lab-{TOKEN}'; JOB=f'pms-market-restore-job-{TOKEN}'
NETWORK='pms-engine-application_default'
def run(args, *, check=True, timeout=60):
    return subprocess.run(args,cwd=ROOT,text=True,capture_output=True,check=check,timeout=timeout)
def wait(test,what,timeout=150):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if test(): return
        x=run(['docker','inspect','--format','{{.State.Status}}',JOB],check=False)
        if x.returncode==0 and x.stdout.strip()=='exited': break
        time.sleep(2)
    x=run(['docker','logs',JOB],check=False)
    y=run(['docker','exec',JOB,'sh','-c','tail -80 /opt/flink/log/*python*.log'],check=False)
    raise RuntimeError(f'{what} failed\n{x.stdout}\n{x.stderr}\n{y.stdout}\n{y.stderr}')
def main():
    parser=argparse.ArgumentParser(); parser.add_argument('savepoint'); a=parser.parse_args()
    if not a.savepoint.startswith('file:/checkpoints/savepoints/savepoint-'): parser.error('Expected an existing local demo savepoint')
    try:
        run(['docker','run','-d','--name',LAB,'--network',NETWORK,'--memory','640m','-e','SERVICES=dynamodb','-e','AWS_DEFAULT_REGION=eu-west-1','localstack/localstack:3.4'])
        wait(lambda:run(['docker','exec',LAB,'curl','-sf','http://localhost:4566/_localstack/init/ready'],check=False).returncode==0,'isolated DynamoDB')
        for name,key in [('price_decision','target_date'),('market_pulse_5min','window_start'),('bookings_created_5min','window_start'),('bookings_cancelled_5min','window_start')]:
            primary='segment_key' if name=='market_pulse_5min' else 'apartment_id'
            run(['docker','exec',LAB,'awslocal','dynamodb','create-table','--table-name',name,
                 '--attribute-definitions',f'AttributeName={primary},AttributeType=S',f'AttributeName={key},AttributeType=S',
                 '--key-schema',f'AttributeName={primary},KeyType=HASH',f'AttributeName={key},KeyType=RANGE',
                 '--billing-mode','PAY_PER_REQUEST','--region','eu-west-1'])
        code='''import os
from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
from market_pulse_job.job import build_job
from market_pulse_job.settings import MarketPulseJobSettings
config=Configuration()
config.set_string('execution.savepoint.path',os.environ['PMS_TEST_SAVEPOINT'])
config.set_string('execution.savepoint.ignore-unclaimed-state','false')
env=StreamExecutionEnvironment.get_execution_environment(configuration=config)
env.add_jars('file:///opt/flink/lib/flink-sql-connector-kafka.jar')
build_job(env,MarketPulseJobSettings())
env.execute('isolated-market-savepoint-test')
'''
        run(['docker','run','-d','--name',JOB,'--network',NETWORK,'--memory','1600m',
             '-v','pms-engine-application_flink-checkpoints:/checkpoints:ro','-e','JAVA_TOOL_OPTIONS=-Xmx640m',
             '-e','MARKET_PULSE_JOB_KAFKA_BOOTSTRAP_SERVERS=kafka:29092',
             '-e',f'MARKET_PULSE_JOB_KAFKA_CONSUMER_GROUP_ID=pms-market-restore-{TOKEN}',
             '-e',f'MARKET_PULSE_JOB_DYNAMODB_ENDPOINT_URL=http://{LAB}:4566',
             '-e','MARKET_PULSE_JOB_CHECKPOINT_STORAGE_PATH=file:///tmp/checkpoints',
             '-e','MARKET_PULSE_JOB_PARALLELISM=1','-e','AWS_ACCESS_KEY_ID=test','-e','AWS_SECRET_ACCESS_KEY=test',
             '-e',f'PMS_TEST_SAVEPOINT={a.savepoint}','pms-platform-flink-history:0.1','python','-c',code])
        def restored():
            r=run(['docker','exec',JOB,'sh','-c',"grep -Ei 'restore|savepoint|RUNNING' /opt/flink/log/*python*.log | tail -80"],check=False)
            text=r.stdout.lower()
            return 'finished restoring from state handle' in text and 'running' in text and 'error' not in text
        wait(restored,'market job restoration')
        print('OK: market-metrics job restored its savepoint in an isolated cluster')
    finally:
        run(['docker','rm','-f','-v',JOB,LAB],check=False)
if __name__=='__main__': main()
