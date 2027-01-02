import json
from urllib.request import urlopen
base='http://localhost:8081'
def get(path):
 with urlopen(base+path,timeout=10) as response:return json.load(response)
for job in get('/jobs/overview')['jobs']:
 points=get('/jobs/'+job['jid']+'/checkpoints')
 completed=points['latest'].get('completed') or {}
 print(json.dumps({'job_id':job['jid'],'name':job['name'],'state':job['state'],'tasks':job['tasks'],'checkpoint_counts':points['counts'],'last_checkpoint':{k:completed.get(k) for k in ('id','status','trigger_timestamp','end_to_end_duration','external_path')},'restored':points['latest'].get('restored')}))
 assert job['state']=='RUNNING'
 assert completed.get('status')=='COMPLETED'
