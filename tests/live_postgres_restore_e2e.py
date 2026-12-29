"""Restore a read-only dump of the live demo database to disposable PostgreSQL.

Reads the restored Iceberg catalog against real S3 using the already-running
scoped history worker credentials. It does not write to the source database,
S3 or the restored catalog. By default the dump is held in memory. Optional flags can retain a copy in S3
or restore a verified scheduled copy; neither tests full platform restoration.
"""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
PG=f'pms-live-restore-{TOKEN}'
NETWORK='pms-engine-application_default'
SOURCE='pms-engine-application-postgres-1'
WORKER='pms-engine-application-lakehouse-consumer-1'
def run(args, *, data=None, check=True, timeout=120):
    return subprocess.run(args,cwd=ROOT,input=data,capture_output=True,check=check,timeout=timeout)
def wait(test,what,timeout=90):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if test(): return
        time.sleep(2)
    raise RuntimeError(f'Timed out waiting for {what}')
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--retain-backup', action='store_true', help='Store and verify a timestamped backup in the approved versioned bucket')
    parser.add_argument('--backup-key', help='Restore a verified scheduled backup from the approved prefix')
    args=parser.parse_args()
    if args.retain_backup and args.backup_key: parser.error('Choose one backup source')
    try:
        if args.backup_key:
            if not args.backup_key.startswith('warehouse/backups/postgres/') or not args.backup_key.endswith('.dump'):
                raise ValueError('Backup key must be inside the approved PostgreSQL backup prefix')
            bucket='pms-demo-history-20261228105830889900000001'
            get=("import boto3,sys; o=boto3.client('s3',region_name='eu-west-1').get_object("
                 "Bucket=sys.argv[1],Key=sys.argv[2]); sys.stdout.buffer.write(o['Body'].read())")
            manifest_key=args.backup_key[:-5]+'.verified.json'
            import json
            manifest=json.loads(run(['docker','exec',WORKER,'/app/.venv/bin/python','-c',get,bucket,manifest_key]).stdout)
            dump=run(['docker','exec',WORKER,'/app/.venv/bin/python','-c',get,bucket,args.backup_key]).stdout
            if manifest.get('key')!=args.backup_key or manifest.get('sha256')!=hashlib.sha256(dump).hexdigest():
                raise RuntimeError('Scheduled backup does not match its verified manifest')
        else:
            dump=run(['docker','exec',SOURCE,'pg_dump','--format=custom','--no-owner','--no-acl','-U','pms','-d','pms']).stdout
        if len(dump)<1000: raise RuntimeError('The source backup is unexpectedly small')
        if args.retain_backup:
            bucket='pms-demo-history-20261228105830889900000001'
            key='warehouse/backups/postgres/' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + TOKEN + '.dump'
            put=("import boto3,sys; boto3.client('s3',region_name='eu-west-1').put_object("
                 "Bucket=sys.argv[1],Key=sys.argv[2],Body=sys.stdin.buffer.read(),ServerSideEncryption='AES256')")
            get=("import boto3,sys; o=boto3.client('s3',region_name='eu-west-1').get_object("
                 "Bucket=sys.argv[1],Key=sys.argv[2]); sys.stdout.buffer.write(o['Body'].read())")
            run(['docker','exec','-i',WORKER,'/app/.venv/bin/python','-c',put,bucket,key],data=dump)
            restored_dump=run(['docker','exec',WORKER,'/app/.venv/bin/python','-c',get,bucket,key]).stdout
            if hashlib.sha256(restored_dump).digest()!=hashlib.sha256(dump).digest():
                raise RuntimeError('S3 backup checksum did not match the source dump')
            dump=restored_dump
            print(f'Verified backup: s3://{bucket}/{key}',flush=True)
        run(['docker','run','-d','--name',PG,'--network',NETWORK,'--memory','512m','-e','POSTGRES_DB=pms','-e','POSTGRES_USER=pms','-e','POSTGRES_PASSWORD=restore-test','postgres:16.9'])
        wait(lambda:run(['docker','exec',PG,'pg_isready','-U','pms'],check=False).returncode==0,'isolated PostgreSQL')
        run(['docker','exec','-i',PG,'pg_restore','--exit-on-error','--no-owner','--no-acl','-U','pms','-d','pms'],data=dump)
        stats=run(['docker','exec',PG,'psql','-U','pms','-d','pms','-tAc',
                   "SELECT (SELECT count(*) FROM pms.accommodation), (SELECT next_offset FROM iceberg_catalog.price_history_offsets WHERE topic='price-decision-events.v1')"]).stdout.decode().strip()
        apartments,offset=map(int,stats.split('|'))
        if apartments!=30 or offset<=0: raise RuntimeError(f'Unexpected restored platform state: {stats}')
        catalog=f'postgresql+psycopg://pms:restore-test@{PG}:5432/pms?options=-csearch_path%3Diceberg_catalog'
        code=("import sys; sys.path.insert(0,'/app/pms-history'); "
              "from lakehouse_consumer.settings import ConsumerSettings; from run_postgres_catalog import postgres_catalog; "
              "s=ConsumerSettings(); t=postgres_catalog(s).load_table(s.iceberg_identifier); "
              "print('S3 sample rows:',t.scan(limit=1).to_arrow().num_rows)")
        read=run(['docker','exec','-e',f'PMS_ICEBERG_CATALOG_URL={catalog}',WORKER,'/app/.venv/bin/python','-c',code])
        if b'S3 sample rows: 1' not in read.stdout: raise RuntimeError('Restored catalog did not read an S3 row')
        print(f'OK: live PostgreSQL dump restored in isolation; {apartments} apartments, history offset {offset}, Iceberg data readable from real S3')
    except subprocess.CalledProcessError as exc:
        if exc.stderr: print(exc.stderr.decode(errors='replace')[-2500:])
        raise
    finally:
        run(['docker','rm','-f','-v',PG],check=False)
if __name__=='__main__': main()
