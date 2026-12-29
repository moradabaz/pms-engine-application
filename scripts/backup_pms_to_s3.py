"""Create and verify a local-demo PostgreSQL backup in the approved S3 prefix.

Uses the running history worker's scoped, temporary role credentials. A verified
manifest is written only after the uploaded dump is read back and checksummed.
The 24-hour schedule is based on the newest verified manifest, not local files.
"""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = 'pms-engine-application-lakehouse-consumer-1'
POSTGRES = 'pms-engine-application-postgres-1'
BUCKET = 'pms-demo-history-20261228105830889900000001'
PREFIX = 'warehouse/backups/postgres/'


def run(args, *, data=None, timeout=180):
    return subprocess.run(args, cwd=ROOT, input=data, capture_output=True, check=True, timeout=timeout)


def worker_python(code, *args, data=None):
    return run(['docker', 'exec', '-i', CONTAINER, '/app/.venv/bin/python', '-c', code, *args], data=data).stdout


def last_verified():
    code = '''import boto3, json, sys
c=boto3.client('s3',region_name='eu-west-1')
times=[]
for page in c.get_paginator('list_objects_v2').paginate(Bucket=sys.argv[1],Prefix=sys.argv[2]):
    times.extend(x['LastModified'].isoformat() for x in page.get('Contents',[]) if x['Key'].endswith('.verified.json'))
print(json.dumps(max(times) if times else None))
'''
    value = json.loads(worker_python(code, BUCKET, PREFIX))
    return datetime.fromisoformat(value) if value else None


def needs_backup(last, now, force=False):
    return force or last is None or last <= now-timedelta(hours=24)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--force', action='store_true')
    args=parser.parse_args()
    path=Path('/private/tmp') / f'pms-history-renewal-{os.getuid()}.lock'
    fd=os.open(path, os.O_WRONLY|os.O_CREAT|getattr(os,'O_NOFOLLOW',0), 0o600)
    if os.fstat(fd).st_uid != os.getuid():
        raise SystemExit('Backup lock is not owned by the current user')
    with os.fdopen(fd,'w') as lock:
        try: fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            print('Credential renewal or backup is in progress; skipping.')
            return
        now=datetime.now(timezone.utc)
        expiry_text=run(['docker','exec',CONTAINER,'printenv','PMS_HISTORY_CREDENTIAL_EXPIRATION']).stdout.decode().strip()
        expiry=datetime.fromisoformat(expiry_text.replace('Z','+00:00'))
        if expiry.tzinfo is None or expiry <= now+timedelta(minutes=10):
            raise SystemExit('History session expires too soon; wait for its renewal before backing up')
        last=last_verified()
        if not needs_backup(last, now, args.force):
            print(f'{now.isoformat()} Last verified backup: {last.isoformat()}; no backup needed.')
            return
        started=now.isoformat()
        dump=run(['docker','exec',POSTGRES,'pg_dump','--format=custom','--no-owner','--no-acl','-U','pms','-d','pms']).stdout
        if len(dump)<1000: raise RuntimeError('PostgreSQL backup is unexpectedly small')
        stem=now.strftime('%Y%m%dT%H%M%SZ')+'-'+uuid.uuid4().hex[:10]
        key=PREFIX+stem+'.dump'; manifest_key=PREFIX+stem+'.verified.json'
        put='''import boto3,sys
boto3.client('s3',region_name='eu-west-1').put_object(Bucket=sys.argv[1],Key=sys.argv[2],Body=sys.stdin.buffer.read(),ServerSideEncryption='AES256')
'''
        get='''import boto3,sys
sys.stdout.buffer.write(boto3.client('s3',region_name='eu-west-1').get_object(Bucket=sys.argv[1],Key=sys.argv[2])['Body'].read())
'''
        worker_python(put,BUCKET,key,data=dump)
        stored=worker_python(get,BUCKET,key)
        digest=hashlib.sha256(dump).hexdigest()
        if hashlib.sha256(stored).hexdigest()!=digest:
            raise RuntimeError('Uploaded PostgreSQL backup checksum did not match')
        manifest={'schema_version':1,'bucket':BUCKET,'key':key,'sha256':digest,'bytes':len(dump),
                  'started_at':started,'verified_at':datetime.now(timezone.utc).isoformat()}
        worker_python(put,BUCKET,manifest_key,data=json.dumps(manifest,sort_keys=True).encode())
        print(f"Verified PostgreSQL backup written to s3://{BUCKET}/{key}; {len(dump)} bytes.",flush=True)


if __name__=='__main__':
    main()
