import datetime,os,pathlib,shlex,subprocess,sys
root=pathlib.Path('/Users/morad/Projects/pms-engine-application')
report=root/'docs/reports/2027-01-02-strategy-trigger-implementation.md'
args=sys.argv[1:]; build=bool(args and args[0]=='--build')
if build:args=args[1:]
if pathlib.Path('/tmp/pms-strategy-tripped').exists():raise SystemExit('Resource guard tripped: refusing new work')
stamp=datetime.datetime.now(datetime.timezone.utc).isoformat()
p=subprocess.Popen(args,cwd=root,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,start_new_session=True,env={**os.environ,'COMPOSE_PARALLEL_LIMIT':'1'})
if build:pathlib.Path('/tmp/pms-strategy-build-pid').write_text(str(p.pid))
lines=[]
for line in p.stdout:
 lines.append(line);print(line,end='',flush=True)
p.wait()
out=''.join(lines)
if build:pathlib.Path('/tmp/pms-strategy-build-pid').unlink(missing_ok=True)
with report.open('a') as f:f.write('\n### '+stamp+'\n\n```sh\n'+shlex.join(args)+'\n```\n\n```text\n'+out.rstrip()+'\nexit_code='+str(p.returncode)+'\n```\n')
sys.exit(p.returncode)
