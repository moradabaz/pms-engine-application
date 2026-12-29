"""Install the current user's local demo credential-renewal LaunchAgent."""
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
LABEL = 'com.pms.demo.history-renewal'
AGENT = Path.home() / 'Library/LaunchAgents' / (LABEL + '.plist')

def main():
    python = shutil.which('python3')
    if not python or not shutil.which('aws') or not shutil.which('docker'):
        raise SystemExit('python3, aws, and docker must be available')
    config = {
        'Label': LABEL,
        'ProgramArguments': [python, str(ROOT / 'scripts/renew_aws_history.py'), '--profile', 'personal',
            '--bucket', 'pms-demo-history-20261228105830889900000001',
            '--role-arn', 'arn:aws:iam::940596268510:role/pms-demo-history-writer'],
        'WorkingDirectory': str(ROOT),
        'EnvironmentVariables': {'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin'},
        'RunAtLoad': True,
        'StartInterval': 300,
        'StandardOutPath': '/private/tmp/pms-demo-history-renewal.log',
        'StandardErrorPath': '/private/tmp/pms-demo-history-renewal-error.log',
    }
    AGENT.parent.mkdir(parents=True, exist_ok=True)
    if AGENT.exists():
        raise SystemExit(f'Agent already exists: {AGENT}. Remove or update it explicitly.')
    with AGENT.open('xb') as out:
        plistlib.dump(config, out)
    os.chmod(AGENT, 0o600)
    domain = f'gui/{os.getuid()}'
    try:
        subprocess.run(['launchctl', 'bootstrap', domain, str(AGENT)], check=True)
    except (OSError, subprocess.CalledProcessError):
        AGENT.unlink(missing_ok=True)
        raise
    print(f'Installed {LABEL}; launchd will check every five minutes.')

if __name__ == '__main__':
    main()
