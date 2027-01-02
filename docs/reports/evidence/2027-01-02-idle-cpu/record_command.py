import datetime, os, pathlib, shlex, subprocess, sys
root=pathlib.Path('/Users/morad/Projects/pms-engine-application')
report=root/'docs/reports/2027-01-02-idle-cpu-investigation.md'
args=sys.argv[1:]
isbuild=bool(args and args[0]=='--build')
if isbuild:args=args[1:]
if pathlib.Path('/tmp/pms-controlled-tripped').exists():raise SystemExit('Resource guard tripped: refusing new work')
started=datetime.datetime.now(datetime.timezone.utc).isoformat()
p=subprocess.Popen(args,cwd=root,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,start_new_session=True,env={**os.environ,'COMPOSE_PARALLEL_LIMIT':'1'})
if isbuild:pathlib.Path('/tmp/pms-controlled-build-pid').write_text(str(p.pid))
output,_=p.communicate()
if isbuild:pathlib.Path('/tmp/pms-controlled-build-pid').unlink(missing_ok=True)
with report.open('a') as f:f.write('\n### '+started+'\n\n```sh\n'+shlex.join(args)+'\n```\n\n```text\n'+output.rstrip()+'\nexit_code='+str(p.returncode)+'\n```\n')
print(output,end='')
sys.exit(p.returncode)
