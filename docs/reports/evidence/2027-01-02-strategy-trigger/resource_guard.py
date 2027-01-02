import datetime, json, os, pathlib, re, signal, subprocess, time
ROOT=pathlib.Path('/Users/morad/Projects/pms-engine-application')
REPORT=ROOT/'docs/reports/2027-01-02-strategy-trigger-implementation.md'
PHASE=pathlib.Path('/tmp/pms-strategy-phase')
STOP=pathlib.Path('/tmp/pms-strategy-stop')
TRIP=pathlib.Path('/tmp/pms-strategy-tripped')
BUILD=pathlib.Path('/tmp/pms-strategy-build-pid')
VM=8321515520

def log(text):
 with REPORT.open('a') as f:f.write('\n'+text+'\n')
 print(text,flush=True)

def command(args,timeout=25):
 r=subprocess.run(args,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout)
 log('```sh\n'+' '.join(args)+'\n```\n```text\n'+r.stdout.rstrip()+'\nexit_code='+str(r.returncode)+'\n```')
 return r

def size(s):
 m=re.match(r'([\d.]+)\s*([A-Za-z]+)',s)
 return float(m[1])*{'B':1,'kB':1000,'KB':1000,'KiB':1024,'MB':1e6,'MiB':1024**2,'GB':1e9,'GiB':1024**3}.get(m[2],1)

hot=0
while not STOP.exists():
 try:
  r=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],capture_output=True,text=True,timeout=20)
  if r.returncode:raise RuntimeError('Docker stats unavailable')
  allrows=[json.loads(line) for line in r.stdout.splitlines() if line.startswith('{')]
  rows=[x for x in allrows if x['Name'].startswith('pms-engine-application-')]
  phase=PHASE.read_text().strip() if PHASE.exists() else 'startup'
  cpu=sum(float(x['CPUPerc'].strip('%')) for x in rows)
  mem=max((float(x['MemPerc'].strip('%')) for x in rows),default=0)
  total=sum(size(x['MemUsage'].split('/')[0].strip()) for x in allrows)/VM*100
  host=subprocess.run(['ps','-Ao','pcpu=,comm='],capture_output=True,text=True,timeout=5).stdout
  backend=sum(float(line.split(None,1)[0]) for line in host.splitlines() if 'com.docker.backend' in line)
  threshold=150 if phase=='idle' else 400
  hot=hot+1 if cpu>=threshold or backend>=500 else 0
  payload={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'phase':phase,'cpu':round(cpu,2),'max_memory_percent':mem,'docker_memory_percent':round(total,2),'docker_backend_cpu':backend,'samples_above_cpu_limit':hot,'containers':rows}
  log('```json\n'+json.dumps(payload)+'\n```')
  if mem>=75 or total>=75:log('WARNING: memory >=75%')
  reason=None
  if mem>=80 or total>=80:reason='memory >=80%'
  elif cpu>=500 or hot>=3:reason='CPU guard exceeded'
  if reason:
   TRIP.write_text(reason)
   log('AUTOMATIC STOP: '+reason)
   if BUILD.exists():
    try:os.killpg(int(BUILD.read_text()),signal.SIGTERM)
    except (OSError,ValueError):pass
   names=[x['Name'] for x in rows]
   heavy=[n for n in names if not any(n.endswith('-'+s+'-1') for s in ('kafka','zookeeper','postgres','localstack'))]
   if heavy:command(['docker','stop','--timeout','5',*heavy],90)
   for service,timeout in (('kafka',60),('zookeeper',20),('localstack',20),('postgres',20)):
    selected=[n for n in names if n.endswith('-'+service+'-1')]
    if selected:command(['docker','stop','--timeout',str(timeout),*selected],timeout+20)
   break
 except Exception as e:
  TRIP.write_text(type(e).__name__+': '+str(e))
  log('MONITOR FAILURE: '+str(e))
  found=subprocess.run(['docker','ps','--format','{{.Names}}'],capture_output=True,text=True,timeout=10)
  names=[n for n in found.stdout.splitlines() if n.startswith('pms-engine-application-')]
  heavy=[n for n in names if not any(n.endswith('-'+v+'-1') for v in ('kafka','zookeeper','postgres','localstack'))]
  if heavy:command(['docker','stop','--timeout','5',*heavy],90)
  for service,limit in (('kafka',60),('zookeeper',20),('localstack',20),('postgres',20)):
   chosen=[n for n in names if n.endswith('-'+service+'-1')]
   if chosen:command(['docker','stop','--timeout',str(limit),*chosen],limit+20)
  break
 time.sleep(5)
log('Resource guard exited')
