"""Install the user's scheduled, verified PostgreSQL demo-backup check."""
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
ROOT=Path(__file__).resolve().parents[1]
LABEL='com.pms.demo.postgres-backup'
AGENT=Path.home()/'Library/LaunchAgents'/(LABEL+'.plist')
def main():
    python=shutil.which('python3')
    if not python or not shutil.which('docker'): raise SystemExit('python3 and docker are required')
    config={'Label':LABEL,'ProgramArguments':[python,str(ROOT/'scripts/backup_pms_to_s3.py')],
            'WorkingDirectory':str(ROOT),'EnvironmentVariables':{'PATH':'/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin'},
            'RunAtLoad':True,'StartInterval':300,'StandardOutPath':'/private/tmp/pms-demo-postgres-backup.log',
            'StandardErrorPath':'/private/tmp/pms-demo-postgres-backup-error.log'}
    AGENT.parent.mkdir(parents=True,exist_ok=True)
    if AGENT.exists(): raise SystemExit(f'Agent already exists: {AGENT}')
    with AGENT.open('xb') as out: plistlib.dump(config,out)
    os.chmod(AGENT,0o600)
    try: subprocess.run(['launchctl','bootstrap',f'gui/{os.getuid()}',str(AGENT)],check=True)
    except (OSError,subprocess.CalledProcessError):
        AGENT.unlink(missing_ok=True); raise
    print(f'Installed {LABEL}; checks every five minutes and backs up at most once per 24 hours.')
if __name__=='__main__': main()
