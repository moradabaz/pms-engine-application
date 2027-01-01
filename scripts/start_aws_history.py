"""Start the experimental history consumer with short-lived AWS credentials.

Credentials enter Docker's container configuration and remain readable by
local Docker administrators until the container is removed. Never print or
write them to a project file. Stop and remove the container after the demo.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--profile', required=True)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--region', default='eu-west-1')
    parser.add_argument('--role-arn')
    parser.add_argument('--allow-user-session', action='store_true')
    parser.add_argument('--consumer-name', default='pms-price-history-bronze-v1')
    parser.add_argument('--batch-size', type=int, default=1500)
    parser.add_argument('--allow-retained-start', action='store_true',
                        help='Start a new consumer at Kafka beginning after explicit source backfill')
    parser.add_argument('--skip-build', action='store_true', help='Use the existing image without contacting image registries')
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 5000:
        parser.error('--batch-size must be between 1 and 5000')
    if bool(args.role_arn) == args.allow_user_session:
        parser.error('Choose exactly one of --role-arn or --allow-user-session')
    if not os.environ.get('PMS_ICEBERG_CATALOG_URL'):
        parser.error('Set PMS_ICEBERG_CATALOG_URL in the environment (do not put credentials in the command line)')
    root = Path(__file__).resolve().parents[1]
    compose = ['docker', 'compose', '-f', 'compose.yml', '-f', 'compose.cdc.yml',
               '-f', 'compose.engine.yml', '-f', 'compose.history.aws.yml',
               '--profile', 'cdc', '--profile', 'engine', '--profile', 'history']
    # Use non-secret placeholders to build and check Kafka/PG first; no S3 call
    # or AWS session is made by the readiness check.
    build_env = os.environ.copy()
    build_env.update(PMS_HISTORY_BUCKET='build-placeholder', PMS_HISTORY_ACCESS_KEY_ID='test',
                     PMS_HISTORY_SECRET_ACCESS_KEY='test', PMS_HISTORY_SESSION_TOKEN='test',
                     PMS_PRICE_HISTORY_CONSUMER=args.consumer_name,
                     PMS_HISTORY_BATCH_SIZE=str(args.batch_size),
                     PMS_HISTORY_ALLOW_RETAINED_START=str(args.allow_retained_start).lower())
    if args.skip_build:
        if subprocess.call(['docker', 'image', 'inspect', 'pms-platform-history:0.1'], cwd=root, env=build_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) != 0:
            raise SystemExit('History consumer not started: local image missing')
    elif subprocess.call(compose + ['build', 'lakehouse-consumer'], cwd=root, env=build_env) != 0:
        raise SystemExit('History consumer not started: image build failed')
    check = compose + ['run', '--rm', '--no-deps', 'lakehouse-consumer',
                       '/app/.venv/bin/python', '/app/pms-history/bronze_consumer.py', '--check']
    if subprocess.call(check, cwd=root, env=build_env) != 0:
        raise SystemExit('History consumer not started: Kafka/PostgreSQL readiness check failed')
    command = ['aws', '--profile', args.profile, 'sts']
    if args.role_arn:
        command += ['assume-role', '--role-arn', args.role_arn, '--role-session-name',
                    'pms-demo-history', '--duration-seconds', '3600']
    else:
        command += ['get-session-token', '--duration-seconds', '3600']
    credentials = json.loads(subprocess.check_output(command, text=True))['Credentials']
    env = os.environ.copy()
    env.update(PMS_HISTORY_BUCKET=args.bucket, PMS_HISTORY_REGION=args.region,
               PMS_HISTORY_ACCESS_KEY_ID=credentials['AccessKeyId'],
               PMS_HISTORY_SECRET_ACCESS_KEY=credentials['SecretAccessKey'],
               PMS_HISTORY_SESSION_TOKEN=credentials['SessionToken'],
               PMS_HISTORY_CREDENTIAL_EXPIRATION=credentials['Expiration'],
               PMS_PRICE_HISTORY_CONSUMER=args.consumer_name,
               PMS_HISTORY_BATCH_SIZE=str(args.batch_size),
               PMS_HISTORY_ALLOW_RETAINED_START=str(args.allow_retained_start).lower())
    print(f"Starting history consumer with temporary credentials expiring at {credentials['Expiration']}", flush=True)
    sys.exit(subprocess.call(compose + ['up', '--no-deps', '-d', 'lakehouse-consumer'], cwd=root, env=env))


if __name__ == '__main__':
    main()
