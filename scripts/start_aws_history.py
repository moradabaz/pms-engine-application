"""Start the experimental history consumer with short-lived AWS credentials.

Credentials enter Docker's container configuration and remain readable by
local Docker administrators until the container is removed. Never print or
write them to a project file. Stop and remove the container after the demo.
"""
import argparse
import json
import os
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--profile', required=True)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--region', default='eu-west-1')
    parser.add_argument('--role-arn')
    parser.add_argument('--allow-user-session', action='store_true')
    args = parser.parse_args()
    if bool(args.role_arn) == args.allow_user_session:
        parser.error('Choose exactly one of --role-arn or --allow-user-session')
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
               PMS_HISTORY_SESSION_TOKEN=credentials['SessionToken'])
    compose = ['docker', 'compose', '-f', 'compose.yml', '-f', 'compose.cdc.yml',
               '-f', 'compose.engine.yml', '-f', 'compose.history.aws.yml',
               '--profile', 'cdc', '--profile', 'engine', '--profile', 'history']
    print(f"Starting history consumer with temporary credentials expiring at {credentials['Expiration']}", flush=True)
    sys.exit(subprocess.call(compose + ['up', '--no-deps', '-d', 'lakehouse-consumer'], env=env))


if __name__ == '__main__':
    main()
