"""Renew the local history worker's scoped AWS role session when needed.

Designed for launchd, not EC2. Credentials remain in the starter process and
Docker container configuration; none are stored in the LaunchAgent or logs.
"""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = 'pms-engine-application-lakehouse-consumer-1'
CATALOG = 'postgresql+psycopg://pms:local-demo-only@postgres:5432/pms?options=-csearch_path%3Diceberg_catalog'


def container_running():
    result = subprocess.run(['docker', 'inspect', '--format', '{{.State.Running}}', CONTAINER],
                            capture_output=True, text=True, timeout=15)
    return result.returncode == 0 and result.stdout.strip() == 'true'


def current_expiration():
    result = subprocess.run(['docker', 'exec', CONTAINER, 'printenv', 'PMS_HISTORY_CREDENTIAL_EXPIRATION'],
                            capture_output=True, text=True, timeout=15)
    if result.returncode or not result.stdout.strip():
        return None
    try:
        value = datetime.fromisoformat(result.stdout.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    return value if value.tzinfo else None


def container_value(name):
    result = subprocess.run(['docker', 'exec', CONTAINER, 'printenv', name],
                            capture_output=True, text=True, timeout=15)
    return result.stdout.strip() if result.returncode == 0 else ''


def needs_renewal(expiry, now, force=False):
    return force or expiry is None or expiry <= now + timedelta(minutes=20)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--profile', default='personal')
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--role-arn', required=True)
    parser.add_argument('--force', action='store_true')
    args = parser.parse_args()
    lock_path = Path('/private/tmp') / f'pms-history-renewal-{os.getuid()}.lock'
    flags = os.O_WRONLY | os.O_CREAT | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(lock_path, flags, 0o600)
    if os.fstat(fd).st_uid != os.getuid():
        raise SystemExit('Renewal lock is not owned by the current user')
    with os.fdopen(fd, 'w') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('Another history renewal is in progress; skipping.')
            return
        now = datetime.now(timezone.utc)
        if not container_running():
            print(f'{now.isoformat()} History consumer is stopped; skipping renewal.')
            return
        expiry = current_expiration()
        if not needs_renewal(expiry, now, args.force):
            print(f'{now.isoformat()} History session valid until {expiry.isoformat()}; no renewal needed.')
            return
        consumer_name = container_value('PMS_PRICE_HISTORY_CONSUMER') or 'pms-price-history-bronze-v1'
        batch_size = container_value('PMS_HISTORY_BATCH_SIZE') or '1500'
        env = os.environ.copy()
        env['PMS_ICEBERG_CATALOG_URL'] = CATALOG
        command = [sys.executable, str(ROOT / 'scripts/start_aws_history.py'), '--profile', args.profile,
                   '--bucket', args.bucket, '--role-arn', args.role_arn, '--skip-build',
                   '--consumer-name', consumer_name, '--batch-size', batch_size, '--allow-retained-start']
        print(f'{now.isoformat()} Renewing the history session for {consumer_name}.', flush=True)
        result = subprocess.run(command, cwd=ROOT, env=env, timeout=240)
        if result.returncode:
            raise SystemExit(f'History renewal failed with status {result.returncode}; launchd will retry.')
        refreshed = current_expiration()
        if not refreshed or refreshed <= datetime.now(timezone.utc) + timedelta(minutes=20):
            raise SystemExit('History consumer did not start with a sufficiently fresh session; launchd will retry.')
        print(f'History session renewed until {refreshed.isoformat()}.', flush=True)


if __name__ == '__main__':
    main()
