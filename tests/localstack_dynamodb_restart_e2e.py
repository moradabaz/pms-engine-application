"""Check whether a disposable LocalStack 3.4 retains a current price on restart.

Uses the same services, persistence flag and init script as the demo; never
restarts the live LocalStack or deletes its volumes.
"""
import json
from pathlib import Path
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
LAB=f'pms-localstack-restart-{TOKEN}'; VOLUME=f'pms-localstack-restart-volume-{TOKEN}'
COMPOSE=['docker','compose','-f','compose.yml','-f','compose.cdc.yml','-f','compose.engine.yml','--profile','cdc','--profile','engine']
def run(args, *, data=None, check=True, timeout=90):
    return subprocess.run(args,cwd=ROOT,input=data,text=True,capture_output=True,check=check,timeout=timeout)
def wait_ready(timeout=120):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        out=run(['docker','exec',LAB,'curl','-sf','http://localhost:4566/_localstack/init/ready'],check=False,timeout=5)
        if out.returncode==0:
            x=json.loads(out.stdout)
            if x.get('completed'):
                if any(s.get('state')!='SUCCESSFUL' for s in x.get('scripts',[])): raise RuntimeError('LocalStack init failed')
                return
        time.sleep(2)
    raise RuntimeError('LocalStack did not become ready')
def main():
    try:
        source=("import boto3,json; d=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',"
                "aws_access_key_id='test',aws_secret_access_key='test'); x=d.scan(TableName='price_decision',Limit=1)['Items']; "
                "assert x; print(json.dumps(x[0]))")
        item=json.loads(run(COMPOSE+['exec','-T','api','python','-c',source]).stdout)
        run(['docker','run','-d','--name',LAB,'--network','pms-engine-application_default','--memory','1g',
             '-e','SERVICES=kinesis,s3,dynamodb,dynamodbstreams','-e','AWS_DEFAULT_REGION=eu-west-1',
             '-e','KINESIS_PROVIDER=kinesalite','-e','PERSISTENCE=1', '-v',f'{VOLUME}:/var/lib/localstack',
             '-v',f'{ROOT}/vendor/pms-price-engine/infra/localstack/init-aws.sh:/etc/localstack/init/ready.d/init-aws.sh:ro',
             'localstack/localstack:3.4'])
        wait_ready()
        put=("import boto3,json,sys; c=boto3.client('dynamodb',endpoint_url='http://localhost:4566',region_name='eu-west-1',"
             "aws_access_key_id='test',aws_secret_access_key='test'); c.put_item(TableName='price_decision',Item=json.load(sys.stdin))")
        get=("import boto3,json,sys; c=boto3.client('dynamodb',endpoint_url='http://localhost:4566',region_name='eu-west-1',"
             "aws_access_key_id='test',aws_secret_access_key='test'); x=json.load(sys.stdin); "
             "print(json.dumps(c.get_item(TableName='price_decision',Key={k:x[k] for k in ('apartment_id','target_date')}).get('Item'))) ")
        def read(): return json.loads(run(['docker','exec','-i',LAB,'python','-c',get],data=json.dumps(item)).stdout)
        run(['docker','exec','-i',LAB,'python','-c',put],data=json.dumps(item))
        if read()!=item: raise RuntimeError('The test price did not persist before restart')
        run(['docker','restart',LAB]); wait_ready()
        restored=read()
        if restored!=item:
            raise RuntimeError('LocalStack did not retain the current price after restart; the init script recreated or reset the table')
        print('OK: isolated LocalStack retained a DynamoDB price after container restart')
    finally:
        run(['docker','rm','-f',LAB],check=False)
        run(['docker','volume','rm',VOLUME],check=False)
if __name__=='__main__': main()
