from datetime import datetime,timezone
import json,re,statistics
from pathlib import Path
start=datetime.fromisoformat(Path('/tmp/pms-idle-window-start').read_text())
end_path=Path('/tmp/pms-idle-window-end')
end=datetime.fromisoformat(end_path.read_text()) if end_path.exists() else datetime.now(timezone.utc)
report=Path('/Users/morad/Projects/pms-engine-application/docs/reports/2027-01-02-idle-cpu-investigation.md')
rows=[]
for m in re.finditer(r'```json\n(.*?)\n```',report.read_text(),re.S):
 try:r=json.loads(m[1])
 except ValueError:continue
 if isinstance(r,dict) and 'docker_backend_cpu' in r and start<=datetime.fromisoformat(r['at'])<=end:rows.append(r)
result={'window_start':str(start),'window_end':str(end),'elapsed_seconds':round((end-start).total_seconds(),1),'samples':len(rows),'containers':{}}
if rows:
 result['sample_span_seconds']=round((datetime.fromisoformat(rows[-1]['at'])-datetime.fromisoformat(rows[0]['at'])).total_seconds(),1)
 result['total_cpu']={'min':min(r['cpu'] for r in rows),'mean':round(statistics.mean(r['cpu'] for r in rows),2),'max':max(r['cpu'] for r in rows)}
 result['max_running_container_memory_over_vm_percent']=max(r['docker_memory_percent'] for r in rows)
 for name in sorted({x['Name'] for r in rows for x in r['containers']}):
  found=[x for r in rows for x in r['containers'] if x['Name']==name]
  cpus=[float(x['CPUPerc'].strip('%')) for x in found]
  result['containers'][name]={'samples':len(cpus),'cpu_min':min(cpus),'cpu_mean':round(statistics.mean(cpus),2),'cpu_max':max(cpus),'memory_percent_max':max(float(x['MemPerc'].strip('%')) for x in found),'last_memory_usage':found[-1]['MemUsage']}
print(json.dumps(result,indent=2))
