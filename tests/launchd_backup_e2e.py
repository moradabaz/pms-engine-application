"""Run the actual backup script through a disposable macOS LaunchAgent.

Creates one additional verified backup in the approved S3 prefix. Removes only
the test agent and local test logs, not the retained backup.
"""
import os
from pathlib import Path
import plistlib
import re
import shutil
import subprocess
import time
import uuid
ROOT=Path(__file__).resolve().parents[1]
TOKEN=uuid.uuid4().hex[:10]
LABEL='com.pms.demo.backup-test-'+TOKEN
PLIST=Path('/private/tmp')/(LABEL+'.plist')
OUT=Path('/private/tmp')/(LABEL+'.log')
ERR=Path('/private/tmp')/(LABEL+'.err')
def run(args, *, check=True):
    return subprocess.run(args,cwd=ROOT,capture_output=True,text=True,check=check,timeout=30)
def main():
    python=shutil.which('python3')
    if not python: raise RuntimeError('python3 missing')
    config={'Label':LABEL,'ProgramArguments':[python,str(ROOT/'scripts/backup_pms_to_s3.py'),'--force'],
            'WorkingDirectory':str(ROOT),'EnvironmentVariables':{'PATH':'/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin'},
            'RunAtLoad':True,'StandardOutPath':str(OUT),'StandardErrorPath':str(ERR)}
    try:
        with PLIST.open('xb') as f: plistlib.dump(config,f)
        os.chmod(PLIST,0o600)
        run(['launchctl','bootstrap',f'gui/{os.getuid()}',str(PLIST)])
        deadline=time.monotonic()+120
        while time.monotonic()<deadline:
            text=OUT.read_text() if OUT.exists() else ''
            match=re.search(r'(warehouse/backups/postgres/[^ ;]+\.dump)',text)
            if match:
                print(f'OK: LaunchAgent created and verified backup {match.group(1)}')
                return
            status=run(['launchctl','print',f'gui/{os.getuid()}/{LABEL}'],check=False)
            if re.search(r'runs = [1-9]', status.stdout) and 'last exit code = ' in status.stdout and 'state = not running' in status.stdout:
                raise RuntimeError(f'Test agent exited without a verified backup: {text}\n{ERR.read_text() if ERR.exists() else ""}')
            time.sleep(2)
        raise RuntimeError(f'Test agent did not finish: {ERR.read_text() if ERR.exists() else ""}')
    finally:
        run(['launchctl','bootout',f'gui/{os.getuid()}',str(PLIST)],check=False)
        for p in (PLIST,OUT,ERR): p.unlink(missing_ok=True)
if __name__=='__main__': main()
