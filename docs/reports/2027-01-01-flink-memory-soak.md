# Two-job Flink memory soak

30-minute reduced-market workload with the experimental memory overlay. No reservation simulator: booking/cancellation branches are not load-tested. Stop load at 80% memory, three consecutive samples above 200% TM CPU or 400% project CPU, missing metrics, or job/consumer failure. Metrics are sampled about every 10 seconds; commands add overhead.

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":559363,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":562803,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:223659

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|223659|2027-01-01 18:05:20.793029+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 11, "in_progress": 0, "completed": 10, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 328, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826845269, "latest_ack_timestamp": 1798826845279, "checkpointed_size": 122656, "state_size": 149146, "end_to_end_duration": 10, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-328", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 4668002, "read-bytes-complete": true, "write-bytes": 2226460, "write-bytes-complete": true, "read-records": 9000, "read-records-complete": true, "write-records": 2250, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 394470, "accumulated-busy-time": 1653.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396656, "accumulated-busy-time": 93.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2250781, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2250, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 390767, "accumulated-busy-time": 5996.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 279, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396579, "accumulated-busy-time": 184.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 279, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396617, "accumulated-busy-time": 97.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 279, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396576, "accumulated-busy-time": 185.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 279, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396562, "accumulated-busy-time": 149.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 11, "in_progress": 0, "completed": 10, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 310, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826842504, "latest_ack_timestamp": 1798826842520, "checkpointed_size": 207871, "state_size": 586512, "end_to_end_duration": 16, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-310", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399418, "accumulated-busy-time": 67.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399296, "accumulated-busy-time": 183.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399278, "accumulated-busy-time": 199.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399279, "accumulated-busy-time": 195.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399287, "accumulated-busy-time": 195.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399289, "accumulated-busy-time": 190.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399294, "accumulated-busy-time": 189.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399301, "accumulated-busy-time": 182.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 531326, "read-bytes-complete": true, "write-bytes": 1030016, "write-bytes-complete": true, "read-records": 1024, "read-records-complete": true, "write-records": 1024, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 396168, "accumulated-busy-time": 3309.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 399258, "accumulated-busy-time": 224.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 810, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 398900, "accumulated-busy-time": 686.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 810, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 398889, "accumulated-busy-time": 690.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 540, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 398867, "accumulated-busy-time": 784.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1080, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 398916, "accumulated-busy-time": 684.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 810, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 398918, "accumulated-busy-time": 684.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 1037584, "read-bytes-complete": true, "write-bytes": 20126685, "write-bytes-complete": true, "read-records": 1024, "read-records-complete": true, "write-records": 3632, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 386482, "accumulated-busy-time": 13063.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 20154159, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 3632, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 326610, "accumulated-busy-time": 72990.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "91071504"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.15"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1415728 java
  831 423412 python3
 1142 418360 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:04:48,651 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29488 next_offset=223403 write_ms=313
2027-01-01 18:04:57,201 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16640 next_offset=223467 write_ms=799
2027-01-01 18:05:04,914 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16590 next_offset=223531 write_ms=323
2027-01-01 18:05:12,692 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16646 next_offset=223595 write_ms=299
2027-01-01 18:05:20,793 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16662 next_offset=223659 write_ms=336

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4122 latest= 2027-01-01T18:00:00+00:00

exit_code=0
```

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml -f compose.price-history.yml -f compose.flink-memory-experiment.yml --profile cdc --profile engine --profile market-simulator run -d --name pms-memory-soak-market --no-deps market-kafka-simulator
```

```text
6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e
time="2027-01-01T19:07:43+01:00" level=warning msg="Found orphan containers (pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-memory-soak-market Creating 
 Container pms-memory-soak-market Created 

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 0B","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.87MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"8.84kB / 39.6kB","PIDs":"2"}
{"BlockIO":"43.3MB / 133MB","CPUPerc":"118.49%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.09%","MemUsage":"2.133GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"98.8MB / 64MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"90.4MB / 11.1MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.20%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"180MB / 25.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.06GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.56%","MemUsage":"600.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"375MB / 835MB","PIDs":"90"}
{"BlockIO":"247MB / 390MB","CPUPerc":"43.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"308MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.62MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"605kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 433MB","CPUPerc":"1.87%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.92%","MemUsage":"73.33MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.3MB / 40.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:07:46.183679+00:00 {"elapsed": 0.0, "memory_pct": 71.09, "cpu_pct": 118.49, "project_cpu_pct": 164.94}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":563092,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":566532,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:223659

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|223659|2027-01-01 18:05:20.793029+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 11, "in_progress": 0, "completed": 10, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 328, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826845269, "latest_ack_timestamp": 1798826845279, "checkpointed_size": 122656, "state_size": 149146, "end_to_end_duration": 10, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-328", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 4676321, "read-bytes-complete": true, "write-bytes": 2254549, "write-bytes-complete": true, "read-records": 9016, "read-records-complete": true, "write-records": 2254, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 555845, "accumulated-busy-time": 1735.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558055, "accumulated-busy-time": 150.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2254933, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2254, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 552545, "accumulated-busy-time": 5674.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558076, "accumulated-busy-time": 144.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557973, "accumulated-busy-time": 197.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558083, "accumulated-busy-time": 134.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557981, "accumulated-busy-time": 186.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 11, "in_progress": 0, "completed": 10, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 310, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826842504, "latest_ack_timestamp": 1798826842520, "checkpointed_size": 207871, "state_size": 586512, "end_to_end_duration": 16, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-310", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560721, "accumulated-busy-time": 220.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560730, "accumulated-busy-time": 205.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560720, "accumulated-busy-time": 214.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560723, "accumulated-busy-time": 207.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560847, "accumulated-busy-time": 91.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560736, "accumulated-busy-time": 199.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560741, "accumulated-busy-time": 198.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560743, "accumulated-busy-time": 197.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 539645, "read-bytes-complete": true, "write-bytes": 1053255, "write-bytes-complete": true, "read-records": 1040, "read-records-complete": true, "write-records": 1040, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557642, "accumulated-busy-time": 3291.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560748, "accumulated-busy-time": 190.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560876, "accumulated-busy-time": 166.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560868, "accumulated-busy-time": 167.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 768, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560843, "accumulated-busy-time": 264.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1536, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560896, "accumulated-busy-time": 160.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560898, "accumulated-busy-time": 160.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 1054023, "read-bytes-complete": true, "write-bytes": 20929289, "write-bytes-complete": true, "read-records": 1040, "read-records-complete": true, "write-records": 3760, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 547943, "accumulated-busy-time": 13160.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 20930057, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 3760, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 485293, "accumulated-busy-time": 75763.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "218997776"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.0"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1415544 java
  831 428416 python3
 1142 417840 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:04:48,651 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29488 next_offset=223403 write_ms=313
2027-01-01 18:04:57,201 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16640 next_offset=223467 write_ms=799
2027-01-01 18:05:04,914 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16590 next_offset=223531 write_ms=323
2027-01-01 18:05:12,692 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16646 next_offset=223595 write_ms=299
2027-01-01 18:05:20,793 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16662 next_offset=223659 write_ms=336

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4140 latest= 2027-01-01T18:05:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.87MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"9.31kB / 44kB","PIDs":"2"}
{"BlockIO":"43.3MB / 133MB","CPUPerc":"105.72%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.20%","MemUsage":"2.136GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99MB / 66.9MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"91.8MB / 11.2MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"181MB / 26MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"1.08%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.10%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.50%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.71MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.08GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.56%","MemUsage":"601MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"376MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 390MB","CPUPerc":"0.51%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"310MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.62MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"605kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 436MB","CPUPerc":"0.22%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.56MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.4MB / 40.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:07:59.548560+00:00 {"elapsed": 13.4, "memory_pct": 71.2, "cpu_pct": 105.72, "project_cpu_pct": 111.35}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.87MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"9.72kB / 52.9kB","PIDs":"2"}
{"BlockIO":"43.3MB / 133MB","CPUPerc":"108.80%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.47%","MemUsage":"2.144GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.1MB / 68MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"92.2MB / 11.3MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.23%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"181MB / 26.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.10%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.09GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.56%","MemUsage":"601MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"377MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 391MB","CPUPerc":"0.42%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"310MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.62MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"605kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 438MB","CPUPerc":"0.21%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.4MB / 40.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:08:11.145002+00:00 {"elapsed": 25.5, "memory_pct": 71.47, "cpu_pct": 108.8, "project_cpu_pct": 110.33}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.87MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"9.93kB / 57.4kB","PIDs":"2"}
{"BlockIO":"43.3MB / 133MB","CPUPerc":"107.49%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.68%","MemUsage":"2.15GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.3MB / 69.7MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.37%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"92.9MB / 11.3MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"182MB / 26.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.36%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.1GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"378MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 391MB","CPUPerc":"0.70%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"311MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.63MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"605kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 440MB","CPUPerc":"1.78%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.47MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.5MB / 40.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:08:23.215531+00:00 {"elapsed": 37.0, "memory_pct": 71.68, "cpu_pct": 107.49, "project_cpu_pct": 110.97}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.89MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"10.8kB / 100kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"107.66%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.50%","MemUsage":"2.145GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.6MB / 71.7MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.05%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"93.5MB / 11.4MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.13%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"183MB / 26.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.65%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.58MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.11GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"379MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 391MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"312MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.63MB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"606kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 442MB","CPUPerc":"0.19%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.5MB / 40.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:08:35.280105+00:00 {"elapsed": 49.1, "memory_pct": 71.5, "cpu_pct": 107.66, "project_cpu_pct": 112.64}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.89MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"11kB / 105kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"108.93%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.31%","MemUsage":"2.139GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.8MB / 73.4MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.06MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"94.2MB / 11.5MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"183MB / 26.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.13GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"380MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 393MB","CPUPerc":"0.34%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"312MB / 1.37GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.64MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"606kB / 362kB","PIDs":"64"}
{"BlockIO":"56.6MB / 444MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.46MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.6MB / 40.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:08:47.348383+00:00 {"elapsed": 61.2, "memory_pct": 71.31, "cpu_pct": 108.93, "project_cpu_pct": 109.84}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":624258,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":627698,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:224283

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|224219|2027-01-01 18:08:41.739569+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.91MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"11.4kB / 113kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"105.62%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.31%","MemUsage":"2.139GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.9MB / 74.4MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.14%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"94.5MB / 11.6MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.32%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"184MB / 26.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"1.11%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.13GB","CPUPerc":"0.73%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"381MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 394MB","CPUPerc":"0.51%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"313MB / 1.38GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.64MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"606kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 444MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.49MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.6MB / 40.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:09:00.150076+00:00 {"elapsed": 74.1, "memory_pct": 71.31, "cpu_pct": 105.62, "project_cpu_pct": 108.61}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.03%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.95MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"12.3kB / 152kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"106.00%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.54%","MemUsage":"2.146GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"100MB / 76.9MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.05%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"95.5MB / 11.6MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"185MB / 26.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.33%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"531MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.03%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.15GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"382MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 394MB","CPUPerc":"0.34%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"314MB / 1.38GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.64MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"607kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 446MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.54MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.7MB / 40.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:09:12.160662+00:00 {"elapsed": 86.1, "memory_pct": 71.54, "cpu_pct": 106.0, "project_cpu_pct": 107.01}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.95MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"12.7kB / 161kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"118.38%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.65%","MemUsage":"2.15GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"100MB / 78.9MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.94%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"96.2MB / 11.7MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"3.44%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"185MB / 26.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.72%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.16GB","CPUPerc":"11.82%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"383MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 395MB","CPUPerc":"64.65%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"315MB / 1.38GB","PIDs":"109"}
{"BlockIO":"64.7MB / 9.65MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"607kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 448MB","CPUPerc":"2.47%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"73.56MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.8MB / 40.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:09:24.224142+00:00 {"elapsed": 98.1, "memory_pct": 71.65, "cpu_pct": 118.38, "project_cpu_pct": 203.64000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.93MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"12.9kB / 165kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"105.87%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.86%","MemUsage":"2.156GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"101MB / 79.9MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"96.5MB / 11.8MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"186MB / 26.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.81%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.17GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.57%","MemUsage":"601.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"384MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 396MB","CPUPerc":"67.96%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.15%","MemUsage":"567.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"315MB / 1.38GB","PIDs":"103"}
{"BlockIO":"64.7MB / 9.65MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"607kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 449MB","CPUPerc":"0.28%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"74.08MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.8MB / 40.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:09:36.290476+00:00 {"elapsed": 110.1, "memory_pct": 71.86, "cpu_pct": 105.87, "project_cpu_pct": 178.56}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.94MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"13.8kB / 208kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"109.05%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.87%","MemUsage":"2.156GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"101MB / 81MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.98%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"96.9MB / 11.8MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.70%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"186MB / 27MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.36%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.18GB","CPUPerc":"5.46%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.60%","MemUsage":"602.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"384MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 397MB","CPUPerc":"28.12%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"316MB / 1.38GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.67MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"608kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 449MB","CPUPerc":"1.67%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"74.09MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"39.9MB / 40.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:09:48.358958+00:00 {"elapsed": 122.2, "memory_pct": 71.87, "cpu_pct": 109.05, "project_cpu_pct": 147.55}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":685278,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":688718,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:224832

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|224787|2027-01-01 18:09:45.633263+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.17%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.94MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"14.2kB / 217kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"105.58%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.94%","MemUsage":"2.158GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"101MB / 83.7MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"98MB / 11.9MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.08%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"187MB / 27.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.28%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.71%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.67MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.2GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.58%","MemUsage":"601.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"386MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 397MB","CPUPerc":"0.49%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"317MB / 1.38GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.67MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"608kB / 363kB","PIDs":"64"}
{"BlockIO":"56.6MB / 451MB","CPUPerc":"0.22%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"74.13MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40MB / 40.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:10:01.157459+00:00 {"elapsed": 135.2, "memory_pct": 71.94, "cpu_pct": 105.58, "project_cpu_pct": 110.71}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.95MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"14.4kB / 221kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"122.26%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.81%","MemUsage":"2.154GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"101MB / 85.6MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.29%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"98.5MB / 12MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.77%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"188MB / 27.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 831MB","CPUPerc":"0.38%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"37.99%","MemUsage":"1.14GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.21GB","CPUPerc":"22.15%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"387MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 398MB","CPUPerc":"2.84%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"318MB / 1.38GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.67MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"608kB / 364kB","PIDs":"64"}
{"BlockIO":"56.6MB / 452MB","CPUPerc":"0.91%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"74.17MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40MB / 40.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:10:13.221959+00:00 {"elapsed": 147.1, "memory_pct": 71.81, "cpu_pct": 122.26, "project_cpu_pct": 154.8}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.66%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"15.3kB / 264kB","PIDs":"2"}
{"BlockIO":"43.3MB / 134MB","CPUPerc":"108.00%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.87%","MemUsage":"2.156GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"101MB / 87.1MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"99.2MB / 12MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"189MB / 27.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.43%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"37.99%","MemUsage":"1.14GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.22GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.58%","MemUsage":"601.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"388MB / 836MB","PIDs":"90"}
{"BlockIO":"247MB / 399MB","CPUPerc":"0.53%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"318MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.68MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"609kB / 364kB","PIDs":"64"}
{"BlockIO":"56.6MB / 453MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.93%","MemUsage":"74.2MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.1MB / 40.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:10:25.288469+00:00 {"elapsed": 159.1, "memory_pct": 71.87, "cpu_pct": 108.0, "project_cpu_pct": 109.93}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"15.5kB / 268kB","PIDs":"2"}
{"BlockIO":"43.3MB / 135MB","CPUPerc":"122.08%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.24%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"102MB / 90.1MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"4.00%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"100MB / 12.1MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.75%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"190MB / 27.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.33%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"37.99%","MemUsage":"1.14GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.73%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.24GB","CPUPerc":"23.93%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"389MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 401MB","CPUPerc":"3.34%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"320MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.68MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"609kB / 364kB","PIDs":"64"}
{"BlockIO":"56.6MB / 455MB","CPUPerc":"1.26%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.2MB / 40.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:10:37.351130+00:00 {"elapsed": 171.2, "memory_pct": 72.24, "cpu_pct": 122.08, "project_cpu_pct": 160.55}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.19%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"15.9kB / 277kB","PIDs":"2"}
{"BlockIO":"43.3MB / 135MB","CPUPerc":"107.64%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.23%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"102MB / 91.2MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.55%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"101MB / 12.2MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"190MB / 27.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"37.99%","MemUsage":"1.14GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.09%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.25GB","CPUPerc":"0.15%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.58%","MemUsage":"601.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"390MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 401MB","CPUPerc":"0.70%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"320MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.69MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"609kB / 364kB","PIDs":"64"}
{"BlockIO":"56.6MB / 456MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.2MB / 40.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:10:49.418703+00:00 {"elapsed": 183.3, "memory_pct": 72.23, "cpu_pct": 107.64, "project_cpu_pct": 109.86}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":746325,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":749765,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:225411

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|225411|2027-01-01 18:10:49.675264+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"16.1kB / 282kB","PIDs":"2"}
{"BlockIO":"43.3MB / 135MB","CPUPerc":"111.86%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.17%","MemUsage":"2.165GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"102MB / 93.2MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.94%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"102MB / 12.3MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.53%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"191MB / 27.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.39%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.55%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.59MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.26GB","CPUPerc":"5.31%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"391MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 402MB","CPUPerc":"1.04%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"321MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.69MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"609kB / 364kB","PIDs":"64"}
{"BlockIO":"56.6MB / 457MB","CPUPerc":"0.43%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.3MB / 40.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:11:02.166004+00:00 {"elapsed": 196.2, "memory_pct": 72.17, "cpu_pct": 111.86, "project_cpu_pct": 125.15}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"17kB / 324kB","PIDs":"2"}
{"BlockIO":"43.3MB / 135MB","CPUPerc":"106.21%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.36%","MemUsage":"2.171GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"102MB / 95.2MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.31%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"102MB / 12.3MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"192MB / 27.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.23%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"532MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.27GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"392MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 402MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"322MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.69MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"610kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 458MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.23MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.3MB / 40.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:11:14.227481+00:00 {"elapsed": 208.1, "memory_pct": 72.36, "cpu_pct": 106.21, "project_cpu_pct": 108.53999999999999}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"17.2kB / 329kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"107.78%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.31%","MemUsage":"2.169GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"103MB / 97.5MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"103MB / 12.4MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.14%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"193MB / 28MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.74%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.29GB","CPUPerc":"0.14%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"393MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 404MB","CPUPerc":"0.42%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"323MB / 1.39GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.7MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"610kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 460MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.34MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.4MB / 40.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:11:26.291107+00:00 {"elapsed": 220.1, "memory_pct": 72.31, "cpu_pct": 107.78, "project_cpu_pct": 109.44}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"17.6kB / 338kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"106.18%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.01%","MemUsage":"2.16GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"103MB / 98.6MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.07MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"104MB / 12.5MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.13%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.75%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"193MB / 28.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.38%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.57%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.29GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.59%","MemUsage":"601.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"394MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 405MB","CPUPerc":"68.24%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.17%","MemUsage":"568.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"324MB / 1.39GB","PIDs":"103"}
{"BlockIO":"64.7MB / 9.7MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"610kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 460MB","CPUPerc":"1.71%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.34MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.4MB / 40.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:11:38.366414+00:00 {"elapsed": 232.2, "memory_pct": 72.01, "cpu_pct": 106.18, "project_cpu_pct": 181.52}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"18.3kB / 376kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"119.44%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.22%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"103MB / 101MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"4.77%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"105MB / 12.5MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"8.71%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"194MB / 28.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.52%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.31GB","CPUPerc":"40.02%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.53%","MemUsage":"630.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"396MB / 837MB","PIDs":"92"}
{"BlockIO":"247MB / 406MB","CPUPerc":"81.24%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.15%","MemUsage":"567.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"325MB / 1.4GB","PIDs":"104"}
{"BlockIO":"64.7MB / 9.72MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"611kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 464MB","CPUPerc":"1.51%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.36MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.5MB / 40.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:11:50.167394+00:00 {"elapsed": 244.3, "memory_pct": 72.22, "cpu_pct": 119.44, "project_cpu_pct": 256.44}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":807070,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":810510,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:226035

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|225915|2027-01-01 18:11:45.8175+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"18.7kB / 385kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"106.38%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.98%","MemUsage":"2.16GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"103MB / 103MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.99%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"105MB / 12.6MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"195MB / 28.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.39%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.32GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.60%","MemUsage":"602MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"396MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 406MB","CPUPerc":"46.46%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"325MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.72MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"611kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 466MB","CPUPerc":"2.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.65MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.6MB / 40.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:12:02.177955+00:00 {"elapsed": 257.0, "memory_pct": 71.98, "cpu_pct": 106.38, "project_cpu_pct": 156.59}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"18.9kB / 389kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"120.11%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.04%","MemUsage":"2.161GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"103MB / 105MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.48%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"106MB / 12.7MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.83%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"196MB / 28.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.34GB","CPUPerc":"2.93%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.60%","MemUsage":"602.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"397MB / 837MB","PIDs":"90"}
{"BlockIO":"247MB / 407MB","CPUPerc":"1.03%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"326MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.72MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"611kB / 365kB","PIDs":"64"}
{"BlockIO":"56.6MB / 469MB","CPUPerc":"1.86%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.6MB / 41MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:12:14.249912+00:00 {"elapsed": 268.1, "memory_pct": 72.04, "cpu_pct": 120.11, "project_cpu_pct": 127.6}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"20kB / 432kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"120.01%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.21%","MemUsage":"2.166GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"104MB / 106MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.00%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"106MB / 12.7MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"196MB / 28.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.59%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.34GB","CPUPerc":"8.62%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.52%","MemUsage":"630.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"398MB / 837MB","PIDs":"92"}
{"BlockIO":"247MB / 408MB","CPUPerc":"0.50%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"327MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.73MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"611kB / 366kB","PIDs":"64"}
{"BlockIO":"56.6MB / 471MB","CPUPerc":"1.81%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.44MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.7MB / 41MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:12:26.315947+00:00 {"elapsed": 280.2, "memory_pct": 72.21, "cpu_pct": 120.01, "project_cpu_pct": 132.76}

Architect steering: warn at 75% TaskManager memory and continue; stop synthetic load at 80%. Existing automatic 80% stop remains active.

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"20.2kB / 437kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"106.69%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.20%","MemUsage":"2.166GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"104MB / 108MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.10%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"107MB / 12.8MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.16%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"197MB / 28.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"4.00%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.57MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.36GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.60%","MemUsage":"602.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"399MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 409MB","CPUPerc":"0.50%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"328MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.73MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"612kB / 366kB","PIDs":"64"}
{"BlockIO":"56.8MB / 491MB","CPUPerc":"0.98%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.88MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.8MB / 41.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:12:38.388904+00:00 {"elapsed": 292.2, "memory_pct": 72.2, "cpu_pct": 106.69, "project_cpu_pct": 112.99}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.96MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"20.8kB / 446kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"107.34%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.11%","MemUsage":"2.163GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"104MB / 109MB","PIDs":"403"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.95%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"108MB / 12.9MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.09%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"197MB / 28.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.40%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.08%","MemUsage":"1.142GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"533MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.37GB","CPUPerc":"8.87%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.52%","MemUsage":"630.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"400MB / 838MB","PIDs":"92"}
{"BlockIO":"247MB / 409MB","CPUPerc":"0.49%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"328MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.73MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"612kB / 366kB","PIDs":"64"}
{"BlockIO":"56.8MB / 493MB","CPUPerc":"1.71%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.8MB / 41.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:12:50.171334+00:00 {"elapsed": 304.3, "memory_pct": 72.11, "cpu_pct": 107.34, "project_cpu_pct": 120.04}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":867094,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":870533,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:226539

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|226539|2027-01-01 18:12:49.834486+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 16, "in_progress": 0, "completed": 15, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 333, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827145271, "latest_ack_timestamp": 1798827145343, "checkpointed_size": 131023, "state_size": 152462, "end_to_end_duration": 72, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-333", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 4676321, "read-bytes-complete": true, "write-bytes": 2254549, "write-bytes-complete": true, "read-records": 9016, "read-records-complete": true, "write-records": 2254, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 555845, "accumulated-busy-time": 1735.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558055, "accumulated-busy-time": 150.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2254933, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2254, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 552545, "accumulated-busy-time": 5674.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558076, "accumulated-busy-time": 144.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557973, "accumulated-busy-time": 197.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 558083, "accumulated-busy-time": 134.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 393, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557981, "accumulated-busy-time": 186.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 16, "in_progress": 0, "completed": 15, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 315, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827142508, "latest_ack_timestamp": 1798827142532, "checkpointed_size": 337800, "state_size": 603535, "end_to_end_duration": 24, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-315", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560721, "accumulated-busy-time": 220.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560730, "accumulated-busy-time": 205.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560720, "accumulated-busy-time": 214.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560723, "accumulated-busy-time": 207.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560847, "accumulated-busy-time": 91.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560736, "accumulated-busy-time": 199.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560741, "accumulated-busy-time": 198.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560743, "accumulated-busy-time": 197.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 539645, "read-bytes-complete": true, "write-bytes": 1053255, "write-bytes-complete": true, "read-records": 1040, "read-records-complete": true, "write-records": 1040, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 557642, "accumulated-busy-time": 3291.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560748, "accumulated-busy-time": 190.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560876, "accumulated-busy-time": 166.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560868, "accumulated-busy-time": 167.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 768, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560843, "accumulated-busy-time": 264.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1536, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560896, "accumulated-busy-time": 160.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1152, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 560898, "accumulated-busy-time": 160.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 1054023, "read-bytes-complete": true, "write-bytes": 20929289, "write-bytes-complete": true, "read-records": 1040, "read-records-complete": true, "write-records": 3760, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 547943, "accumulated-busy-time": 13160.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 20930057, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 3760, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 485293, "accumulated-busy-time": 75763.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "218997776"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.0"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1454608 java
  831 428600 python3
 1142 417380 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:12:17,681 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16600 next_offset=226227 write_ms=330
2027-01-01 18:12:25,807 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16423 next_offset=226291 write_ms=449
2027-01-01 18:12:33,725 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29457 next_offset=226411 write_ms=291
2027-01-01 18:12:41,724 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16474 next_offset=226475 write_ms=334
2027-01-01 18:12:49,835 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16414 next_offset=226539 write_ms=296

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4158 latest= 2027-01-01T18:10:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.97MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"21kB / 450kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"105.77%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.11%","MemUsage":"2.163GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"104MB / 112MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"108MB / 12.9MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.14%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"198MB / 28.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.30%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.14%","MemUsage":"90.12MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"3"}
{"BlockIO":"297MB / 4.38GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.61%","MemUsage":"602.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"401MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 409MB","CPUPerc":"0.39%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"329MB / 1.4GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.74MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"612kB / 366kB","PIDs":"64"}
{"BlockIO":"56.8MB / 495MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.9MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.9MB / 41.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:13:03.516071+00:00 {"elapsed": 317.4, "memory_pct": 72.11, "cpu_pct": 105.77, "project_cpu_pct": 110.21}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.98MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"21.9kB / 493kB","PIDs":"2"}
{"BlockIO":"43.3MB / 136MB","CPUPerc":"106.90%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.43%","MemUsage":"2.173GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"104MB / 113MB","PIDs":"403"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"109MB / 13MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.89%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"199MB / 29MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 832MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.91%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.39GB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.53%","MemUsage":"630.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"402MB / 838MB","PIDs":"92"}
{"BlockIO":"247MB / 410MB","CPUPerc":"0.42%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"330MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.74MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"613kB / 366kB","PIDs":"64"}
{"BlockIO":"56.8MB / 498MB","CPUPerc":"0.05%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.94%","MemUsage":"74.96MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"40.9MB / 41.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:13:15.577152+00:00 {"elapsed": 329.4, "memory_pct": 72.43, "cpu_pct": 106.9, "project_cpu_pct": 112.71000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.98MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"22.1kB / 497kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"106.77%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.51%","MemUsage":"2.175GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"105MB / 115MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.09%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"110MB / 13.1MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.68%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"200MB / 29.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.41GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.61%","MemUsage":"602.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"403MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 412MB","CPUPerc":"0.40%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"331MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.75MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"613kB / 366kB","PIDs":"64"}
{"BlockIO":"56.8MB / 499MB","CPUPerc":"1.72%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.03MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41MB / 41.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:13:27.647892+00:00 {"elapsed": 341.5, "memory_pct": 72.51, "cpu_pct": 106.77, "project_cpu_pct": 112.13}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.98MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"22.5kB / 506kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"105.50%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.61%","MemUsage":"2.178GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"105MB / 116MB","PIDs":"403"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"110MB / 13.1MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"200MB / 29.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.53%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.41GB","CPUPerc":"8.76%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.53%","MemUsage":"630.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"403MB / 838MB","PIDs":"92"}
{"BlockIO":"247MB / 412MB","CPUPerc":"0.50%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"331MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.75MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"613kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 500MB","CPUPerc":"1.69%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.03MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41MB / 41.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:13:39.714154+00:00 {"elapsed": 353.5, "memory_pct": 72.61, "cpu_pct": 105.5, "project_cpu_pct": 120.51}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.99MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"23.3kB / 545kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"113.02%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.54%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"105MB / 119MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.37%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"111MB / 13.2MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.41%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"201MB / 29.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"1.17%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.43GB","CPUPerc":"8.30%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.61%","MemUsage":"602.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"405MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 412MB","CPUPerc":"1.53%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"332MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.75MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"613kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 502MB","CPUPerc":"2.25%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.06MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.1MB / 41.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:13:51.184935+00:00 {"elapsed": 365.6, "memory_pct": 72.54, "cpu_pct": 113.02, "project_cpu_pct": 130.24}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":928098,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":931538,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:227163

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|227043|2027-01-01 18:13:45.690656+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"42.99MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"23.7kB / 554kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"105.14%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.46%","MemUsage":"2.174GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"105MB / 120MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"112MB / 13.3MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.26%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"201MB / 29.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.41%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.44GB","CPUPerc":"9.06%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.54%","MemUsage":"631MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"405MB / 838MB","PIDs":"92"}
{"BlockIO":"247MB / 414MB","CPUPerc":"66.50%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"333MB / 1.41GB","PIDs":"103"}
{"BlockIO":"64.7MB / 9.76MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"614kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 502MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.14MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.2MB / 41.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:14:04.126522+00:00 {"elapsed": 378.0, "memory_pct": 72.46, "cpu_pct": 105.14, "project_cpu_pct": 181.59}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"23.9kB / 558kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"106.06%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.39%","MemUsage":"2.172GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"105MB / 122MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"112MB / 13.4MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.41%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"202MB / 29.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"534MB / 476MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.45GB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.61%","MemUsage":"602.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"407MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 414MB","CPUPerc":"50.11%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"334MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.76MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"614kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 504MB","CPUPerc":"1.80%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.16MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.2MB / 41.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:14:16.193377+00:00 {"elapsed": 390.0, "memory_pct": 72.39, "cpu_pct": 106.06, "project_cpu_pct": 164.02}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.02MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"25kB / 601kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"109.24%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.56%","MemUsage":"2.177GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"106MB / 123MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.69%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"113MB / 13.4MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"8.00%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"203MB / 29.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.29%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.46GB","CPUPerc":"3.95%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"602.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"407MB / 838MB","PIDs":"90"}
{"BlockIO":"247MB / 415MB","CPUPerc":"1.29%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"334MB / 1.41GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.78MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"614kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 504MB","CPUPerc":"1.90%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.2MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.3MB / 41.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:14:28.261066+00:00 {"elapsed": 402.1, "memory_pct": 72.56, "cpu_pct": 109.24, "project_cpu_pct": 125.52}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.01MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"25.2kB / 606kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"105.88%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.47%","MemUsage":"2.174GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"106MB / 126MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.61%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"114MB / 13.5MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.28%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"204MB / 29.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.33%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.64%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.59MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.48GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.62%","MemUsage":"602.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"409MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 417MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"336MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.78MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"615kB / 367kB","PIDs":"64"}
{"BlockIO":"56.8MB / 506MB","CPUPerc":"1.96%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.3MB / 41.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:14:40.191141+00:00 {"elapsed": 414.2, "memory_pct": 72.47, "cpu_pct": 105.88, "project_cpu_pct": 112.75}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.02MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"25.7kB / 614kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"106.27%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.58%","MemUsage":"2.177GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"106MB / 127MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.19%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.61%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"114MB / 13.6MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"3.77%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"204MB / 29.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.49GB","CPUPerc":"1.48%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"603.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"410MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 417MB","CPUPerc":"0.55%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"336MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.78MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.49%","MemUsage":"118.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"615kB / 368kB","PIDs":"64"}
{"BlockIO":"56.8MB / 507MB","CPUPerc":"1.69%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.23MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.4MB / 41.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:14:52.196816+00:00 {"elapsed": 426.1, "memory_pct": 72.58, "cpu_pct": 106.27, "project_cpu_pct": 114.42}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":989110,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":992550,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:227705

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|227667|2027-01-01 18:14:49.652581+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.64%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.04MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"26.5kB / 657kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"106.70%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.52%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"106MB / 129MB","PIDs":"403"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.61%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"115MB / 13.6MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"205MB / 30MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.5GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.62%","MemUsage":"602.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"411MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 418MB","CPUPerc":"0.44%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"337MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.79MB","CPUPerc":"0.10%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"615kB / 368kB","PIDs":"64"}
{"BlockIO":"56.8MB / 508MB","CPUPerc":"0.20%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.25MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.5MB / 41.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:15:05.196360+00:00 {"elapsed": 439.0, "memory_pct": 72.52, "cpu_pct": 106.7, "project_cpu_pct": 108.62}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.03MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"26.7kB / 662kB","PIDs":"2"}
{"BlockIO":"43.3MB / 137MB","CPUPerc":"123.41%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.45%","MemUsage":"2.174GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 132MB","PIDs":"402"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"3.80%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.61%","MemUsage":"66.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"116MB / 13.7MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.42%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"206MB / 30.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.09%","MemUsage":"1.143GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"2.01%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.52GB","CPUPerc":"44.41%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"603.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"412MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 419MB","CPUPerc":"3.15%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"338MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.79MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"616kB / 368kB","PIDs":"64"}
{"BlockIO":"56.8MB / 510MB","CPUPerc":"0.99%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.27MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.5MB / 41.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:15:17.267447+00:00 {"elapsed": 451.1, "memory_pct": 72.45, "cpu_pct": 123.41, "project_cpu_pct": 184.69}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.19%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.04MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"27.3kB / 670kB","PIDs":"2"}
{"BlockIO":"43.3MB / 138MB","CPUPerc":"106.99%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.48%","MemUsage":"2.174GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 134MB","PIDs":"404"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.07%","Container":"32fed123a776657cd2a35a73ed6130e2d869b672e87adc304e96d37fe76c4268","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.08MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"117MB / 13.8MB","PIDs":"1"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.22%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"207MB / 30.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.53GB","CPUPerc":"16.94%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.55%","MemUsage":"631.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"413MB / 839MB","PIDs":"92"}
{"BlockIO":"247MB / 420MB","CPUPerc":"0.63%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"339MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.82MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"616kB / 368kB","PIDs":"64"}
{"BlockIO":"56.8MB / 511MB","CPUPerc":"1.78%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.29MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.6MB / 41.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:15:29.354877+00:00 {"elapsed": 463.2, "memory_pct": 72.48, "cpu_pct": 106.99, "project_cpu_pct": 127.25999999999999}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"0B / 0B","CPUPerc":"4.11%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.76%","MemUsage":"59.6MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"334kB / 17kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.04MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"28.4kB / 675kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"120.84%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.44%","MemUsage":"2.173GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 135MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"7.53%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"208MB / 30.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"1.44%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"535MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.74%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.54GB","CPUPerc":"51.47%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.55%","MemUsage":"631.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"414MB / 839MB","PIDs":"92"}
{"BlockIO":"247MB / 421MB","CPUPerc":"3.82%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"340MB / 1.42GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.83MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"617kB / 368kB","PIDs":"64"}
{"BlockIO":"56.8MB / 512MB","CPUPerc":"3.15%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.6MB / 41.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:15:41.191029+00:00 {"elapsed": 475.3, "memory_pct": 72.44, "cpu_pct": 120.84, "project_cpu_pct": 196.27}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 0B","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.78%","MemUsage":"59.79MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"1.15MB / 75.3kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.05MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"29.1kB / 713kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"106.39%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.59%","MemUsage":"2.178GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 138MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.14%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"208MB / 30.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.56GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"603MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"415MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 421MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"341MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.83MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"617kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 513MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.6MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.7MB / 41.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:15:53.251091+00:00 {"elapsed": 487.1, "memory_pct": 72.59, "cpu_pct": 106.39, "project_cpu_pct": 107.67}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1050172,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1053612,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:228291

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|228291|2027-01-01 18:15:53.736426+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.62%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.95%","MemUsage":"61.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"1.95MB / 168kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.06MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"29.5kB / 722kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"107.13%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.63%","MemUsage":"2.179GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 140MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.37%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"209MB / 30.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.38%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.91%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.57GB","CPUPerc":"13.01%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"603.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"417MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 422MB","CPUPerc":"73.03%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.22%","MemUsage":"573.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"342MB / 1.43GB","PIDs":"104"}
{"BlockIO":"64.7MB / 9.83MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"618kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 514MB","CPUPerc":"0.41%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.45MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.8MB / 41.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:16:06.238559+00:00 {"elapsed": 500.1, "memory_pct": 72.63, "cpu_pct": 107.13, "project_cpu_pct": 204.97}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"1.10%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.95%","MemUsage":"61.05MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2.36MB / 232kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.06MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"29.9kB / 731kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"105.65%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.76%","MemUsage":"2.183GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"107MB / 141MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.19%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"210MB / 30.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 833MB","CPUPerc":"0.39%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.58GB","CPUPerc":"11.97%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.63%","MemUsage":"603.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"417MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 423MB","CPUPerc":"72.60%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"342MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.84MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"618kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 515MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.8MB / 41.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:16:18.301978+00:00 {"elapsed": 512.1, "memory_pct": 72.76, "cpu_pct": 105.65, "project_cpu_pct": 192.15}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"3.71%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.95%","MemUsage":"61.09MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"3.34MB / 301kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.07MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"30.6kB / 769kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"122.61%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.66%","MemUsage":"2.18GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"108MB / 143MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.59%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"211MB / 30.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.47%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.6GB","CPUPerc":"22.43%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.57%","MemUsage":"631.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"419MB / 839MB","PIDs":"92"}
{"BlockIO":"247MB / 424MB","CPUPerc":"35.54%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"343MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.84MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"618kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 516MB","CPUPerc":"1.11%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.55MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"41.9MB / 41.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:16:30.199323+00:00 {"elapsed": 524.2, "memory_pct": 72.66, "cpu_pct": 122.61, "project_cpu_pct": 192.67}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"1.02%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.96%","MemUsage":"61.12MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"3.74MB / 379kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.07MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"31kB / 778kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"107.42%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.71%","MemUsage":"2.181GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"108MB / 145MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.22%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"211MB / 31MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"1.16%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.82%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.6GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.64%","MemUsage":"603.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"419MB / 839MB","PIDs":"90"}
{"BlockIO":"247MB / 425MB","CPUPerc":"0.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"344MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.85MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"619kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 518MB","CPUPerc":"1.96%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.46MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42MB / 41.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:16:42.205151+00:00 {"elapsed": 536.1, "memory_pct": 72.71, "cpu_pct": 107.42, "project_cpu_pct": 116.49}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.13%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.96%","MemUsage":"61.14MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.42MB / 436kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.07MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"31.2kB / 783kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"107.15%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.70%","MemUsage":"2.181GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"108MB / 146MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.21%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"212MB / 31.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.62GB","CPUPerc":"17.44%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.56%","MemUsage":"631.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"420MB / 840MB","PIDs":"92"}
{"BlockIO":"247MB / 425MB","CPUPerc":"0.54%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"345MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.85MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"619kB / 369kB","PIDs":"64"}
{"BlockIO":"56.8MB / 521MB","CPUPerc":"1.70%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.51MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42MB / 42MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:16:54.282652+00:00 {"elapsed": 548.1, "memory_pct": 72.7, "cpu_pct": 107.15, "project_cpu_pct": 127.55000000000001}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1111195,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1114635,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:228859

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|228795|2027-01-01 18:16:49.714689+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.96%","MemUsage":"61.17MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.77MB / 498kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"32.1kB / 825kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"106.72%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.94%","MemUsage":"2.188GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"108MB / 147MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.17%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"212MB / 31.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.58%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.63MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.63GB","CPUPerc":"36.47%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.64%","MemUsage":"603.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"421MB / 840MB","PIDs":"90"}
{"BlockIO":"247MB / 426MB","CPUPerc":"0.40%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"345MB / 1.43GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.85MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"619kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 523MB","CPUPerc":"0.22%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.52MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.1MB / 42MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:17:07.251230+00:00 {"elapsed": 561.1, "memory_pct": 72.94, "cpu_pct": 106.72, "project_cpu_pct": 147.97}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.97%","MemUsage":"61.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"5.73MB / 582kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"32.3kB / 830kB","PIDs":"2"}
{"BlockIO":"43.3MB / 139MB","CPUPerc":"105.54%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.88%","MemUsage":"2.187GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"109MB / 150MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.57%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"213MB / 31.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"536MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.64GB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.56%","MemUsage":"631.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"422MB / 840MB","PIDs":"92"}
{"BlockIO":"247MB / 427MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"346MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.87MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"619kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 527MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.57MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.1MB / 42MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:17:19.324449+00:00 {"elapsed": 573.1, "memory_pct": 72.88, "cpu_pct": 105.54, "project_cpu_pct": 107.12}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.97%","MemUsage":"61.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"6.09MB / 645kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"32.7kB / 839kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"106.03%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.82%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"109MB / 151MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"214MB / 31.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"537MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.65GB","CPUPerc":"34.30%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.64%","MemUsage":"603.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"423MB / 840MB","PIDs":"90"}
{"BlockIO":"247MB / 428MB","CPUPerc":"0.44%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"347MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.87MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"620kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 528MB","CPUPerc":"0.22%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.61MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.2MB / 42.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:17:31.200622+00:00 {"elapsed": 585.2, "memory_pct": 72.82, "cpu_pct": 106.03, "project_cpu_pct": 141.56}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.08%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.97%","MemUsage":"61.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"6.76MB / 702kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"32.9kB / 843kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"106.59%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.77%","MemUsage":"2.183GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"109MB / 153MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.20%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"214MB / 31.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.37%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"537MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.56MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.66GB","CPUPerc":"17.27%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.56%","MemUsage":"631.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"424MB / 840MB","PIDs":"92"}
{"BlockIO":"247MB / 429MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"347MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.88MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"620kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 531MB","CPUPerc":"2.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.72MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.3MB / 42.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:17:43.262288+00:00 {"elapsed": 597.1, "memory_pct": 72.77, "cpu_pct": 106.59, "project_cpu_pct": 127.18}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"12.3kB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.97%","MemUsage":"61.22MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"7.4MB / 791kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"33.9kB / 886kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"107.05%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.05%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"109MB / 154MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"215MB / 31.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"537MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.68GB","CPUPerc":"18.79%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.91%","MemUsage":"611.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"425MB / 840MB","PIDs":"92"}
{"BlockIO":"247MB / 429MB","CPUPerc":"0.44%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"348MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.88MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"620kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 533MB","CPUPerc":"1.76%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.6MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.3MB / 42.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:17:55.329000+00:00 {"elapsed": 609.2, "memory_pct": 73.05, "cpu_pct": 107.05, "project_cpu_pct": 128.69}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1172250,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1175690,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:229419

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|229419|2027-01-01 18:17:54.019877+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 21, "in_progress": 0, "completed": 20, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 338, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827445273, "latest_ack_timestamp": 1798827445284, "checkpointed_size": 129294, "state_size": 160591, "end_to_end_duration": 11, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-338", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 5103887, "read-bytes-complete": true, "write-bytes": 2455033, "write-bytes-complete": true, "read-records": 9840, "read-records-complete": true, "write-records": 2460, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 861663, "accumulated-busy-time": 3642.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 865821, "accumulated-busy-time": 110.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2461649, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2460, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 857042, "accumulated-busy-time": 8902.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 583, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 865383, "accumulated-busy-time": 562.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 583, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 865337, "accumulated-busy-time": 558.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 583, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 865388, "accumulated-busy-time": 555.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 583, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 865321, "accumulated-busy-time": 571.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 21, "in_progress": 0, "completed": 20, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 320, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827442512, "latest_ack_timestamp": 1798827444102, "checkpointed_size": 239494, "state_size": 634920, "end_to_end_duration": 1590, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-320", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868561, "accumulated-busy-time": 106.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868567, "accumulated-busy-time": 94.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868561, "accumulated-busy-time": 98.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868559, "accumulated-busy-time": 97.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868573, "accumulated-busy-time": 91.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868571, "accumulated-busy-time": 90.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868582, "accumulated-busy-time": 83.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868584, "accumulated-busy-time": 81.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 967211, "read-bytes-complete": true, "write-bytes": 1856113, "write-bytes-complete": true, "read-records": 1864, "read-records-complete": true, "write-records": 1864, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 863935, "accumulated-busy-time": 4724.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868585, "accumulated-busy-time": 78.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1722, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868568, "accumulated-busy-time": 200.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1722, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868561, "accumulated-busy-time": 200.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 1148, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868217, "accumulated-busy-time": 616.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2296, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868609, "accumulated-busy-time": 172.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 1722, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 868610, "accumulated-busy-time": 173.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 1888954, "read-bytes-complete": true, "write-bytes": 37448973, "write-bytes-complete": true, "read-records": 1864, "read-records-complete": true, "write-records": 6704, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 845037, "accumulated-busy-time": 23690.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 37482676, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 6704, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 728889, "accumulated-busy-time": 139893.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "341630480"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.0"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1492636 java
  831 430468 python3
 1142 415708 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:17:21,698 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16399 next_offset=229107 write_ms=326
2027-01-01 18:17:28,265 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16418 next_offset=229171 write_ms=361
2027-01-01 18:17:37,639 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16415 next_offset=229235 write_ms=372
2027-01-01 18:17:44,837 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16405 next_offset=229299 write_ms=309
2027-01-01 18:17:54,020 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29462 next_offset=229419 write_ms=433

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4176 latest= 2027-01-01T18:15:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.98%","MemUsage":"61.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"8.36MB / 850kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"34.2kB / 890kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"105.45%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.85%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"109MB / 157MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"216MB / 31.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.36%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.22%","MemUsage":"1.147GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"537MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.69GB","CPUPerc":"7.30%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.65%","MemUsage":"603.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"426MB / 840MB","PIDs":"91"}
{"BlockIO":"247MB / 430MB","CPUPerc":"73.12%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"349MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.88MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"621kB / 370kB","PIDs":"64"}
{"BlockIO":"56.8MB / 536MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.64MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.4MB / 42.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:18:08.834029+00:00 {"elapsed": 622.7, "memory_pct": 72.85, "cpu_pct": 105.45, "project_cpu_pct": 186.62}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"0.33%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.98%","MemUsage":"61.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"8.8MB / 914kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"34.6kB / 899kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"107.78%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.89%","MemUsage":"2.187GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"110MB / 158MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"8.39%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"216MB / 31.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"1.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.22%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"537MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.7GB","CPUPerc":"2.29%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"426MB / 840MB","PIDs":"91"}
{"BlockIO":"247MB / 430MB","CPUPerc":"68.11%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"350MB / 1.44GB","PIDs":"104"}
{"BlockIO":"64.7MB / 9.89MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"621kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 538MB","CPUPerc":"0.12%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.66MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.4MB / 42.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:18:20.192091+00:00 {"elapsed": 634.7, "memory_pct": 72.89, "cpu_pct": 107.78, "project_cpu_pct": 188.5}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"7.98%","MemUsage":"61.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"9.91MB / 984kB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"35.3kB / 938kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"105.14%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.92%","MemUsage":"2.188GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"110MB / 161MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.17%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"218MB / 32.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"1.21%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.22%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.72GB","CPUPerc":"0.14%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.65%","MemUsage":"603.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"428MB / 840MB","PIDs":"93"}
{"BlockIO":"247MB / 431MB","CPUPerc":"67.27%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"351MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.89MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"621kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 540MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.95%","MemUsage":"75.75MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.5MB / 42.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:18:32.190765+00:00 {"elapsed": 646.1, "memory_pct": 72.92, "cpu_pct": 105.14, "project_cpu_pct": 174.18}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"0.80%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.04%","MemUsage":"61.72MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"10.4MB / 1.06MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"35.7kB / 946kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"107.49%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.85%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"110MB / 162MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"218MB / 32.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.22%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.73GB","CPUPerc":"4.58%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.66%","MemUsage":"604.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"429MB / 840MB","PIDs":"93"}
{"BlockIO":"247MB / 433MB","CPUPerc":"3.20%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"351MB / 1.44GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.9MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"622kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 541MB","CPUPerc":"0.22%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"75.79MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.6MB / 42.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:18:44.257301+00:00 {"elapsed": 658.1, "memory_pct": 72.85, "cpu_pct": 107.49, "project_cpu_pct": 116.74}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.04%","MemUsage":"61.72MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"11.1MB / 1.12MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"35.9kB / 951kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"104.97%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.83%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"110MB / 164MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"219MB / 32.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.22%","MemUsage":"1.147GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.74GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.65%","MemUsage":"603.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"430MB / 841MB","PIDs":"93"}
{"BlockIO":"247MB / 433MB","CPUPerc":"0.60%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"489.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"352MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.9MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"622kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 542MB","CPUPerc":"1.67%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"75.84MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.6MB / 42.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:18:56.325485+00:00 {"elapsed": 670.2, "memory_pct": 72.83, "cpu_pct": 104.97, "project_cpu_pct": 107.88}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1233260,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1236700,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:229987

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|229923|2027-01-01 18:18:49.571356+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"2.96MB / 7.73MB","CPUPerc":"3.47%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.04%","MemUsage":"61.71MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"11.9MB / 1.19MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"36.8kB / 994kB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"123.33%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.09%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"110MB / 166MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.71%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"220MB / 32.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.21%","MemUsage":"1.146GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.71%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.14%","MemUsage":"90.13MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"3"}
{"BlockIO":"297MB / 4.75GB","CPUPerc":"20.61%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.66%","MemUsage":"603.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"431MB / 841MB","PIDs":"93"}
{"BlockIO":"247MB / 434MB","CPUPerc":"2.76%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"490MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"353MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.9MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"622kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 543MB","CPUPerc":"0.92%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"75.85MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.7MB / 42.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:19:09.294192+00:00 {"elapsed": 683.2, "memory_pct": 73.09, "cpu_pct": 123.33, "project_cpu_pct": 160.96}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.09%","MemUsage":"62.16MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"12.7MB / 1.27MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.16%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"37.2kB / 1MB","PIDs":"2"}
{"BlockIO":"43.3MB / 140MB","CPUPerc":"105.28%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.94%","MemUsage":"2.188GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"111MB / 168MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"220MB / 32.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 834MB","CPUPerc":"0.28%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.16%","MemUsage":"1.145GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.77GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.66%","MemUsage":"603.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"432MB / 841MB","PIDs":"93"}
{"BlockIO":"247MB / 435MB","CPUPerc":"0.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"490MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"354MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.92MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"622kB / 371kB","PIDs":"64"}
{"BlockIO":"56.8MB / 545MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"75.95MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.7MB / 42.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:19:21.190952+00:00 {"elapsed": 695.2, "memory_pct": 72.94, "cpu_pct": 105.28, "project_cpu_pct": 106.61}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.98%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.17MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"13.5MB / 1.37MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"37.4kB / 1.01MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"121.76%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.02%","MemUsage":"2.191GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"111MB / 170MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.32%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"221MB / 32.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.43%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.78GB","CPUPerc":"22.74%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.66%","MemUsage":"604MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"433MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 436MB","CPUPerc":"3.14%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"355MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.92MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"623kB / 372kB","PIDs":"64"}
{"BlockIO":"56.8MB / 546MB","CPUPerc":"1.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.8MB / 42.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:19:33.259918+00:00 {"elapsed": 707.1, "memory_pct": 73.02, "cpu_pct": 121.76, "project_cpu_pct": 159.56}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.12%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.17MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"13.9MB / 1.43MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.60%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.1MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"38.3kB / 1.05MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"106.45%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.09%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"111MB / 172MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"222MB / 32.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.79GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.66%","MemUsage":"604MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"434MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 437MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"490MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"356MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.93MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"623kB / 372kB","PIDs":"64"}
{"BlockIO":"56.8MB / 547MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"75.98MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.8MB / 42.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:19:45.328525+00:00 {"elapsed": 719.2, "memory_pct": 73.09, "cpu_pct": 106.45, "project_cpu_pct": 108.15}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.35%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"15MB / 1.51MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"38.5kB / 1.05MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"123.14%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.15%","MemUsage":"2.194GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"111MB / 174MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.55%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"223MB / 32.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.81GB","CPUPerc":"19.47%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"436MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 437MB","CPUPerc":"2.61%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"357MB / 1.45GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.93MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"623kB / 372kB","PIDs":"64"}
{"BlockIO":"56.8MB / 548MB","CPUPerc":"2.09%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.01MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"42.9MB / 42.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:19:57.400914+00:00 {"elapsed": 731.3, "memory_pct": 73.15, "cpu_pct": 123.14, "project_cpu_pct": 156.71}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1294325,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1297765,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:230611

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|230547|2027-01-01 18:19:53.924399+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.98%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.18MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"15.5MB / 1.58MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"38.9kB / 1.06MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"108.83%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.85%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"111MB / 176MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"223MB / 33MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.81GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"436MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 438MB","CPUPerc":"0.44%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.17%","MemUsage":"490MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"357MB / 1.46GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.93MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"624kB / 372kB","PIDs":"64"}
{"BlockIO":"56.8MB / 549MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.02MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43MB / 42.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:20:10.172998+00:00 {"elapsed": 744.2, "memory_pct": 72.85, "cpu_pct": 108.83, "project_cpu_pct": 110.92}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.69%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.18MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"16.2MB / 1.63MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.09MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"39.1kB / 1.07MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"108.05%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.85%","MemUsage":"2.186GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"112MB / 178MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"224MB / 33.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"1.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"538MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.83GB","CPUPerc":"3.58%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"437MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 439MB","CPUPerc":"36.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.85%","MemUsage":"543.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"358MB / 1.46GB","PIDs":"107"}
{"BlockIO":"64.7MB / 9.94MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"624kB / 372kB","PIDs":"64"}
{"BlockIO":"56.8MB / 550MB","CPUPerc":"0.16%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.04MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43MB / 42.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:20:22.201512+00:00 {"elapsed": 756.1, "memory_pct": 72.85, "cpu_pct": 108.05, "project_cpu_pct": 151.66}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"1.34%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"17MB / 1.72MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.12MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"40.2kB / 1.11MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"105.25%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.02%","MemUsage":"2.191GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"112MB / 180MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"225MB / 33.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.84GB","CPUPerc":"0.14%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"439MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 440MB","CPUPerc":"67.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"359MB / 1.46GB","PIDs":"104"}
{"BlockIO":"64.7MB / 9.94MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"624kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 552MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.07MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.1MB / 42.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:20:34.268053+00:00 {"elapsed": 768.1, "memory_pct": 73.02, "cpu_pct": 105.25, "project_cpu_pct": 174.76}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.39%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.19MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"17.7MB / 1.78MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.12MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"40.4kB / 1.11MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"106.07%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.84%","MemUsage":"2.185GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"112MB / 182MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.79%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"226MB / 33.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.86GB","CPUPerc":"2.49%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"440MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 440MB","CPUPerc":"2.86%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"360MB / 1.46GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.94MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"624kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 553MB","CPUPerc":"0.11%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.09MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.2MB / 42.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:20:46.349942+00:00 {"elapsed": 780.2, "memory_pct": 72.84, "cpu_pct": 106.07, "project_cpu_pct": 118.22999999999999}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.98%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"18MB / 1.84MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.13MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"40.8kB / 1.12MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"106.48%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.92%","MemUsage":"2.188GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"112MB / 183MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.13%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"226MB / 33.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.86GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"440MB / 841MB","PIDs":"92"}
{"BlockIO":"247MB / 441MB","CPUPerc":"1.16%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"360MB / 1.46GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.95MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"625kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 554MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.11MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.2MB / 42.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:20:58.421120+00:00 {"elapsed": 792.3, "memory_pct": 72.92, "cpu_pct": 106.48, "project_cpu_pct": 109.35000000000001}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1355333,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1358773,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:231115

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|231115|2027-01-01 18:20:57.850994+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.19%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.2MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"19MB / 1.91MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.18MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"41.5kB / 1.16MB","PIDs":"2"}
{"BlockIO":"43.3MB / 142MB","CPUPerc":"105.93%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.00%","MemUsage":"2.19GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"113MB / 185MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.40%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"227MB / 33.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.88GB","CPUPerc":"1.23%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.67%","MemUsage":"604.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"442MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 441MB","CPUPerc":"0.52%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"362MB / 1.46GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.95MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"625kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 555MB","CPUPerc":"0.28%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.32MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.3MB / 42.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:21:11.220744+00:00 {"elapsed": 805.3, "memory_pct": 73.0, "cpu_pct": 105.93, "project_cpu_pct": 109.97000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"2.57%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.21MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"19.5MB / 2MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.18MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"41.9kB / 1.17MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"124.83%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"113MB / 187MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"4.82%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"228MB / 33.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"2.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.89GB","CPUPerc":"15.88%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"442MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 443MB","CPUPerc":"2.36%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"362MB / 1.46GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.97MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"625kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 556MB","CPUPerc":"0.77%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.33MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.4MB / 42.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:21:23.285408+00:00 {"elapsed": 817.2, "memory_pct": 73.06, "cpu_pct": 124.83, "project_cpu_pct": 153.7}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.21MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"20MB / 2.05MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.18MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"42.1kB / 1.18MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"103.86%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.11%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"113MB / 188MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"228MB / 33.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.9GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"443MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 444MB","CPUPerc":"0.38%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"363MB / 1.47GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.97MB","CPUPerc":"0.10%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"626kB / 373kB","PIDs":"64"}
{"BlockIO":"56.8MB / 557MB","CPUPerc":"0.25%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.23MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.4MB / 42.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:21:35.350432+00:00 {"elapsed": 829.2, "memory_pct": 73.11, "cpu_pct": 103.86, "project_cpu_pct": 105.2}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.21MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"20.4MB / 2.11MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.23MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"43kB / 1.22MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"110.11%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.41%","MemUsage":"2.202GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"113MB / 189MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"229MB / 33.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.91GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"444MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 445MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"363MB / 1.47GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.98MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"626kB / 374kB","PIDs":"64"}
{"BlockIO":"56.8MB / 559MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.26MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.4MB / 42.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:21:47.423697+00:00 {"elapsed": 841.3, "memory_pct": 73.41, "cpu_pct": 110.11, "project_cpu_pct": 111.28}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.22MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"21.3MB / 2.19MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.23MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"43.2kB / 1.22MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"104.07%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.15%","MemUsage":"2.195GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"113MB / 191MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.24%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"230MB / 34.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.93GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"445MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 445MB","CPUPerc":"2.06%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"364MB / 1.47GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.98MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"626kB / 374kB","PIDs":"64"}
{"BlockIO":"57.1MB / 563MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.32MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.5MB / 43MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:21:59.491781+00:00 {"elapsed": 853.4, "memory_pct": 73.15, "cpu_pct": 104.07, "project_cpu_pct": 108.94}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1416406,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1419846,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:231739

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|231675|2027-01-01 18:21:53.618959+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.49%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.22MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"21.7MB / 2.26MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.23MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"43.7kB / 1.23MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"108.59%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.20%","MemUsage":"2.196GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"114MB / 192MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.45%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"230MB / 34.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 835MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.54%","MemUsage":"1.156GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"539MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.94GB","CPUPerc":"2.35%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.69%","MemUsage":"605MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"446MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 446MB","CPUPerc":"0.70%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"365MB / 1.47GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.98MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"627kB / 374kB","PIDs":"64"}
{"BlockIO":"57.1MB / 565MB","CPUPerc":"0.15%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.32MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.6MB / 43MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:22:12.202153+00:00 {"elapsed": 866.4, "memory_pct": 73.2, "cpu_pct": 108.59, "project_cpu_pct": 114.17}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.23MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"22.5MB / 2.31MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.54%","MemUsage":"43.24MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"43.9kB / 1.24MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"106.19%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.25%","MemUsage":"2.197GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"114MB / 195MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"7.86%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"231MB / 34.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.54%","MemUsage":"1.156GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"540MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.95GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.68%","MemUsage":"604.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"447MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 447MB","CPUPerc":"0.52%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"366MB / 1.47GB","PIDs":"84"}
{"BlockIO":"64.7MB / 9.99MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"627kB / 374kB","PIDs":"64"}
{"BlockIO":"57.1MB / 567MB","CPUPerc":"1.74%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.33MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.6MB / 43.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:22:24.258913+00:00 {"elapsed": 878.1, "memory_pct": 73.25, "cpu_pct": 106.19, "project_cpu_pct": 116.82}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"1.28%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.23MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"23.3MB / 2.41MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.28MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"44.8kB / 1.28MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"105.92%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.23%","MemUsage":"2.197GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"114MB / 197MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"3.77%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"232MB / 34.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.54%","MemUsage":"1.156GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"540MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.53%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.96GB","CPUPerc":"9.36%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.69%","MemUsage":"605MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"448MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 448MB","CPUPerc":"44.46%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.88%","MemUsage":"545.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"367MB / 1.47GB","PIDs":"107"}
{"BlockIO":"64.7MB / 9.99MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"627kB / 374kB","PIDs":"64"}
{"BlockIO":"57.1MB / 570MB","CPUPerc":"0.72%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.36MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.7MB / 43.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:22:36.327885+00:00 {"elapsed": 890.2, "memory_pct": 73.23, "cpu_pct": 105.92, "project_cpu_pct": 169.45}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.23MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"24MB / 2.46MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.28MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"45.1kB / 1.28MB","PIDs":"2"}
{"BlockIO":"43.3MB / 143MB","CPUPerc":"104.91%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.18%","MemUsage":"2.195GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"114MB / 199MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.13%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"233MB / 34.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"2.37%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.156GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"540MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.98GB","CPUPerc":"0.16%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.69%","MemUsage":"604.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"449MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 448MB","CPUPerc":"67.10%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"368MB / 1.47GB","PIDs":"104"}
{"BlockIO":"64.7MB / 9.99MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"627kB / 374kB","PIDs":"64"}
{"BlockIO":"57.1MB / 572MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.37MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.8MB / 43.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:22:48.389947+00:00 {"elapsed": 902.3, "memory_pct": 73.18, "cpu_pct": 104.91, "project_cpu_pct": 174.94}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.39%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.23MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"24.5MB / 2.52MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.3MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"45.5kB / 1.29MB","PIDs":"2"}
{"BlockIO":"43.3MB / 144MB","CPUPerc":"107.06%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"114MB / 200MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.65%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"233MB / 34.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.40%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.55%","MemUsage":"1.156GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"540MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.09%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 4.98GB","CPUPerc":"2.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"450MB / 842MB","PIDs":"91"}
{"BlockIO":"247MB / 448MB","CPUPerc":"70.88%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"368MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"628kB / 375kB","PIDs":"64"}
{"BlockIO":"57.1MB / 574MB","CPUPerc":"0.10%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.39MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.8MB / 43.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:23:00.192739+00:00 {"elapsed": 914.3, "memory_pct": 73.06, "cpu_pct": 107.06, "project_cpu_pct": 181.8}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1477117,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1480557,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:232281

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|232243|2027-01-01 18:22:57.623138+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 26, "in_progress": 0, "completed": 25, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 343, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827745232, "latest_ack_timestamp": 1798827745270, "checkpointed_size": 133138, "state_size": 161784, "end_to_end_duration": 38, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-343", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 5527303, "read-bytes-complete": true, "write-bytes": 2641511, "write-bytes-complete": true, "read-records": 10656, "read-records-complete": true, "write-records": 2664, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 1165423, "accumulated-busy-time": 5056.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1171046, "accumulated-busy-time": 58.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2666332, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2664, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1158277, "accumulated-busy-time": 12841.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 773, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1170793, "accumulated-busy-time": 326.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 773, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1170915, "accumulated-busy-time": 154.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 773, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1170799, "accumulated-busy-time": 317.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 773, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1170846, "accumulated-busy-time": 220.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 26, "in_progress": 0, "completed": 25, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 325, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798827742469, "latest_ack_timestamp": 1798827742490, "checkpointed_size": 240869, "state_size": 661732, "end_to_end_duration": 21, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-325", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173711, "accumulated-busy-time": 129.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173671, "accumulated-busy-time": 163.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173659, "accumulated-busy-time": 174.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173612, "accumulated-busy-time": 217.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173724, "accumulated-busy-time": 113.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173721, "accumulated-busy-time": 113.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173630, "accumulated-busy-time": 208.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173642, "accumulated-busy-time": 197.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 1390627, "read-bytes-complete": true, "write-bytes": 2682523, "write-bytes-complete": true, "read-records": 2680, "read-records-complete": true, "write-records": 2680, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1168009, "accumulated-busy-time": 5823.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173643, "accumulated-busy-time": 194.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2292, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173540, "accumulated-busy-time": 401.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2292, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173532, "accumulated-busy-time": 402.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 1528, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173786, "accumulated-busy-time": 220.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 3056, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173578, "accumulated-busy-time": 377.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2292, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1173587, "accumulated-busy-time": 370.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 2715749, "read-bytes-complete": true, "write-bytes": 53373036, "write-bytes-complete": true, "read-records": 2680, "read-records-complete": true, "write-records": 9584, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1139763, "accumulated-busy-time": 34137.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 53406919, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 9584, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 968430, "accumulated-busy-time": 205525.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "88970784"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.15"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1479584 java
  831 431984 python3
 1142 411904 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:22:25,612 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16564 next_offset=231931 write_ms=265
2027-01-01 18:22:32,408 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29849 next_offset=232051 write_ms=310
2027-01-01 18:22:41,610 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16568 next_offset=232115 write_ms=306
2027-01-01 18:22:49,663 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16576 next_offset=232179 write_ms=296
2027-01-01 18:22:57,623 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16583 next_offset=232243 write_ms=311

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4194 latest= 2027-01-01T18:20:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.82%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.24MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"25.8MB / 2.6MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.20%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.33MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"46.6kB / 1.33MB","PIDs":"2"}
{"BlockIO":"43.3MB / 144MB","CPUPerc":"106.60%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.20%","MemUsage":"2.196GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"115MB / 203MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.08%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"234MB / 34.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"1.18%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"540MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5GB","CPUPerc":"8.94%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.62%","MemUsage":"633.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"451MB / 843MB","PIDs":"92"}
{"BlockIO":"247MB / 450MB","CPUPerc":"0.74%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"369MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"628kB / 375kB","PIDs":"64"}
{"BlockIO":"57.1MB / 577MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"43.9MB / 43.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:23:13.590565+00:00 {"elapsed": 927.5, "memory_pct": 73.2, "cpu_pct": 106.6, "project_cpu_pct": 118.69}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.25MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"26.6MB / 2.69MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.33MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"46.8kB / 1.34MB","PIDs":"2"}
{"BlockIO":"43.3MB / 144MB","CPUPerc":"106.15%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.92%","MemUsage":"2.188GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"115MB / 206MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.52%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"235MB / 34.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.71%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.02GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.69%","MemUsage":"604.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"453MB / 843MB","PIDs":"90"}
{"BlockIO":"247MB / 451MB","CPUPerc":"0.40%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"370MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"628kB / 375kB","PIDs":"64"}
{"BlockIO":"57.1MB / 580MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.45MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44MB / 43.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:23:25.659999+00:00 {"elapsed": 939.5, "memory_pct": 72.92, "cpu_pct": 106.15, "project_cpu_pct": 108.10000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.91%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.14%","MemUsage":"62.5MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"27MB / 2.73MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.17%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.34MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"47.2kB / 1.35MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"106.05%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.04%","MemUsage":"2.191GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"115MB / 207MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"235MB / 35MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.56%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.02GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.69%","MemUsage":"604.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"453MB / 843MB","PIDs":"90"}
{"BlockIO":"247MB / 452MB","CPUPerc":"0.49%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"371MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"629kB / 375kB","PIDs":"64"}
{"BlockIO":"57.1MB / 581MB","CPUPerc":"0.21%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.96%","MemUsage":"76.45MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44MB / 43.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:23:37.725025+00:00 {"elapsed": 951.6, "memory_pct": 73.04, "cpu_pct": 106.05, "project_cpu_pct": 111.91}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.48%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.10%","MemUsage":"62.24MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"27.9MB / 2.81MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.38MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"47.9kB / 1.39MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"115.25%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.23%","MemUsage":"2.197GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"115MB / 208MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.47%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.86%","MemUsage":"38.03MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"236MB / 35.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.03GB","CPUPerc":"16.66%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"454MB / 843MB","PIDs":"90"}
{"BlockIO":"247MB / 452MB","CPUPerc":"2.97%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"372MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"629kB / 375kB","PIDs":"64"}
{"BlockIO":"57.1MB / 600MB","CPUPerc":"0.90%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.87MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.1MB / 43.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:23:49.799241+00:00 {"elapsed": 963.7, "memory_pct": 73.23, "cpu_pct": 115.25, "project_cpu_pct": 145.24}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.11%","MemUsage":"62.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"28.6MB / 2.88MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.18%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.38MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"48.3kB / 1.4MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"105.67%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.32%","MemUsage":"2.2GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"116MB / 211MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"237MB / 35.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 477MB","PIDs":"181"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.05GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"455MB / 843MB","PIDs":"90"}
{"BlockIO":"247MB / 453MB","CPUPerc":"0.46%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"373MB / 1.48GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"629kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 601MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.88MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.1MB / 43.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:24:01.206856+00:00 {"elapsed": 975.7, "memory_pct": 73.32, "cpu_pct": 105.67, "project_cpu_pct": 107.05}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1538127,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1541567,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:232867

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|232867|2027-01-01 18:24:01.758614+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.94%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.11%","MemUsage":"62.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"29.4MB / 2.95MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.38MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"48.5kB / 1.4MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"122.22%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.16%","MemUsage":"2.195GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"116MB / 212MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.78%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"238MB / 35.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 477MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.06GB","CPUPerc":"5.65%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"457MB / 843MB","PIDs":"91"}
{"BlockIO":"247MB / 454MB","CPUPerc":"1.08%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"374MB / 1.49GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"629kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 603MB","CPUPerc":"0.25%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.92MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.2MB / 43.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:24:14.201556+00:00 {"elapsed": 988.1, "memory_pct": 73.16, "cpu_pct": 122.22, "project_cpu_pct": 132.4}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.99%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.11%","MemUsage":"62.27MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"29.8MB / 3.02MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.43MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"49.4kB / 1.44MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"107.29%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.13%","MemUsage":"2.194GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"116MB / 214MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"238MB / 35.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.44%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.07GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"457MB / 843MB","PIDs":"91"}
{"BlockIO":"247MB / 455MB","CPUPerc":"0.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"374MB / 1.49GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"630kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 603MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.93MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.2MB / 43.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:24:26.268898+00:00 {"elapsed": 1000.1, "memory_pct": 73.13, "cpu_pct": 107.29, "project_cpu_pct": 109.47000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.89%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"30.9MB / 3.11MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.43MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"49.6kB / 1.45MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"117.94%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.30%","MemUsage":"2.199GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"116MB / 217MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.76%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"240MB / 35.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.28%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.85%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.09GB","CPUPerc":"23.33%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"459MB / 843MB","PIDs":"91"}
{"BlockIO":"247MB / 456MB","CPUPerc":"9.70%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.39%","MemUsage":"507.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"375MB / 1.49GB","PIDs":"100"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"630kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 605MB","CPUPerc":"1.34%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.98MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.3MB / 43.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:24:38.338543+00:00 {"elapsed": 1012.2, "memory_pct": 73.3, "cpu_pct": 117.94, "project_cpu_pct": 167.22}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"31.3MB / 3.15MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.43MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"50kB / 1.46MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"104.63%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.33%","MemUsage":"2.2GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"116MB / 218MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.17%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"240MB / 35.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.43%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.1GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.70%","MemUsage":"605.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"459MB / 843MB","PIDs":"91"}
{"BlockIO":"247MB / 456MB","CPUPerc":"57.49%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.10%","MemUsage":"563.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"376MB / 1.49GB","PIDs":"109"}
{"BlockIO":"64.7MB / 10MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"630kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 606MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.4MB / 43.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:24:50.209888+00:00 {"elapsed": 1024.3, "memory_pct": 73.33, "cpu_pct": 104.63, "project_cpu_pct": 163.06}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"4.11%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"32MB / 3.22MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.11%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"50.2kB / 1.46MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"121.48%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.10%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"117MB / 220MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"7.69%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"241MB / 35.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.49%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.11GB","CPUPerc":"26.52%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.72%","MemUsage":"605.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"460MB / 843MB","PIDs":"91"}
{"BlockIO":"247MB / 457MB","CPUPerc":"78.33%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"377MB / 1.49GB","PIDs":"104"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"631kB / 376kB","PIDs":"64"}
{"BlockIO":"57.1MB / 607MB","CPUPerc":"1.37%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.4MB / 43.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:25:02.219630+00:00 {"elapsed": 1036.1, "memory_pct": 73.1, "cpu_pct": 121.48, "project_cpu_pct": 240.22}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1599140,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1602580,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:233435

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|233371|2027-01-01 18:24:58.714173+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"32.6MB / 3.28MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.47MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"51.1kB / 1.5MB","PIDs":"2"}
{"BlockIO":"43.3MB / 145MB","CPUPerc":"107.26%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.14%","MemUsage":"2.194GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"117MB / 221MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.16%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"241MB / 36MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 836MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"541MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.12GB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.71%","MemUsage":"605.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"461MB / 844MB","PIDs":"90"}
{"BlockIO":"247MB / 458MB","CPUPerc":"0.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"378MB / 1.49GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"631kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 609MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.04MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.5MB / 43.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:25:15.183716+00:00 {"elapsed": 1049.1, "memory_pct": 73.14, "cpu_pct": 107.26, "project_cpu_pct": 108.44000000000001}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"33.3MB / 3.37MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.03%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.47MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"51.3kB / 1.51MB","PIDs":"2"}
{"BlockIO":"43.3MB / 146MB","CPUPerc":"104.90%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"117MB / 223MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.87%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"242MB / 36.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.14GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.71%","MemUsage":"605.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"462MB / 844MB","PIDs":"90"}
{"BlockIO":"247MB / 459MB","CPUPerc":"0.34%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"378MB / 1.49GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"631kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 610MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.13MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.6MB / 43.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:25:27.248123+00:00 {"elapsed": 1061.1, "memory_pct": 73.06, "cpu_pct": 104.9, "project_cpu_pct": 107.61}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"1.48%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"33.6MB / 3.43MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.48MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"51.7kB / 1.52MB","PIDs":"2"}
{"BlockIO":"43.3MB / 146MB","CPUPerc":"104.64%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"117MB / 224MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"11.45%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"242MB / 36.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.51%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.15GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.71%","MemUsage":"605.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"463MB / 844MB","PIDs":"91"}
{"BlockIO":"247MB / 460MB","CPUPerc":"0.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"379MB / 1.49GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"631kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 611MB","CPUPerc":"0.23%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.14MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.6MB / 43.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:25:39.315221+00:00 {"elapsed": 1073.2, "memory_pct": 73.06, "cpu_pct": 104.64, "project_cpu_pct": 122.21}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.44%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"34.5MB / 3.5MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"52.4kB / 1.55MB","PIDs":"2"}
{"BlockIO":"43.3MB / 146MB","CPUPerc":"123.84%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.32%","MemUsage":"2.2GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"117MB / 227MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.22%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.85%","MemUsage":"38.03MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"243MB / 36.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"179"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.16GB","CPUPerc":"20.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.71%","MemUsage":"605.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"464MB / 844MB","PIDs":"91"}
{"BlockIO":"247MB / 460MB","CPUPerc":"4.36%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"380MB / 1.5GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"632kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 612MB","CPUPerc":"1.15%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.18MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.7MB / 43.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:25:51.251878+00:00 {"elapsed": 1085.3, "memory_pct": 73.32, "cpu_pct": 123.84, "project_cpu_pct": 159.66}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.22%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"35MB / 3.58MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.51MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"52.8kB / 1.56MB","PIDs":"2"}
{"BlockIO":"43.3MB / 146MB","CPUPerc":"105.40%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.13%","MemUsage":"2.194GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"118MB / 228MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.47%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"244MB / 36.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.48%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.17GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.71%","MemUsage":"605.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"465MB / 844MB","PIDs":"91"}
{"BlockIO":"247MB / 461MB","CPUPerc":"0.49%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"380MB / 1.5GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"632kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 613MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.7MB / 43.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:26:03.320994+00:00 {"elapsed": 1097.2, "memory_pct": 73.13, "cpu_pct": 105.4, "project_cpu_pct": 108.36}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1660237,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1663677,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:233995

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|233995|2027-01-01 18:26:02.462118+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"35.6MB / 3.63MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.51MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"53kB / 1.57MB","PIDs":"2"}
{"BlockIO":"43.3MB / 146MB","CPUPerc":"106.34%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.09%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"118MB / 229MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"245MB / 36.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.19GB","CPUPerc":"7.75%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.36%","MemUsage":"625.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"466MB / 844MB","PIDs":"93"}
{"BlockIO":"247MB / 462MB","CPUPerc":"0.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"381MB / 1.5GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"632kB / 377kB","PIDs":"64"}
{"BlockIO":"57.1MB / 614MB","CPUPerc":"0.12%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.16MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.8MB / 43.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:26:16.298653+00:00 {"elapsed": 1110.2, "memory_pct": 73.09, "cpu_pct": 106.34, "project_cpu_pct": 115.5}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"36MB / 3.7MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"53.9kB / 1.61MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"124.86%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.74%","MemUsage":"2.212GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"118MB / 231MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.09%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"245MB / 36.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.19GB","CPUPerc":"16.94%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.64%","MemUsage":"634MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"467MB / 844MB","PIDs":"93"}
{"BlockIO":"247MB / 463MB","CPUPerc":"0.51%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.18%","MemUsage":"490.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"382MB / 1.5GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"633kB / 378kB","PIDs":"64"}
{"BlockIO":"57.1MB / 615MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.99MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.8MB / 43.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:26:28.365254+00:00 {"elapsed": 1122.2, "memory_pct": 73.74, "cpu_pct": 124.86, "project_cpu_pct": 142.93}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"37.2MB / 3.78MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"54.1kB / 1.62MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"105.31%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.62%","MemUsage":"2.208GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"118MB / 234MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"246MB / 36.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.33%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.21GB","CPUPerc":"25.44%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.65%","MemUsage":"634.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"468MB / 844MB","PIDs":"93"}
{"BlockIO":"247MB / 464MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"490.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"383MB / 1.5GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"633kB / 378kB","PIDs":"64"}
{"BlockIO":"57.3MB / 617MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.92MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"44.9MB / 44MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:26:40.239577+00:00 {"elapsed": 1134.3, "memory_pct": 73.62, "cpu_pct": 105.31, "project_cpu_pct": 131.81}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.88%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"37.7MB / 3.85MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"54.5kB / 1.62MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"107.78%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.69%","MemUsage":"2.211GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"118MB / 235MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.66%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"247MB / 36.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.39%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.22GB","CPUPerc":"5.69%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.64%","MemUsage":"634.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"469MB / 844MB","PIDs":"92"}
{"BlockIO":"247MB / 464MB","CPUPerc":"19.04%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.61%","MemUsage":"524.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"384MB / 1.5GB","PIDs":"100"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"633kB / 378kB","PIDs":"64"}
{"BlockIO":"57.3MB / 620MB","CPUPerc":"0.31%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.2MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45MB / 44MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:26:52.238095+00:00 {"elapsed": 1146.2, "memory_pct": 73.69, "cpu_pct": 107.78, "project_cpu_pct": 135.88}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"38.4MB / 3.9MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"54.7kB / 1.63MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"106.10%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.53%","MemUsage":"2.206GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"119MB / 237MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"247MB / 37MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"1.13%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"542MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.23GB","CPUPerc":"0.16%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.72%","MemUsage":"605.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"470MB / 844MB","PIDs":"90"}
{"BlockIO":"247MB / 465MB","CPUPerc":"67.64%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.15%","MemUsage":"567.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"384MB / 1.5GB","PIDs":"103"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"633kB / 378kB","PIDs":"64"}
{"BlockIO":"57.3MB / 622MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.1MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45MB / 44MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:27:04.303515+00:00 {"elapsed": 1158.2, "memory_pct": 73.53, "cpu_pct": 106.1, "project_cpu_pct": 175.51}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1721219,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1724659,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:234563

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|234499|2027-01-01 18:26:57.467408+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.91%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"39.2MB / 3.99MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"55.6kB / 1.67MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"108.20%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.71%","MemUsage":"2.211GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"119MB / 239MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.38%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"248MB / 37.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"543MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.25GB","CPUPerc":"5.22%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"471MB / 844MB","PIDs":"90"}
{"BlockIO":"247MB / 466MB","CPUPerc":"1.30%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"385MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"634kB / 378kB","PIDs":"64"}
{"BlockIO":"57.3MB / 625MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.2MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.1MB / 44.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:27:17.286812+00:00 {"elapsed": 1171.2, "memory_pct": 73.71, "cpu_pct": 108.2, "project_cpu_pct": 117.45}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"39.9MB / 4.07MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.16%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"56kB / 1.68MB","PIDs":"2"}
{"BlockIO":"43.3MB / 147MB","CPUPerc":"105.78%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.24%","MemUsage":"2.197GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"119MB / 241MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"249MB / 37.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"543MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.26GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.72%","MemUsage":"605.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"472MB / 844MB","PIDs":"90"}
{"BlockIO":"247MB / 467MB","CPUPerc":"0.52%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"386MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"634kB / 378kB","PIDs":"64"}
{"BlockIO":"57.3MB / 628MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.27MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.2MB / 44.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:27:29.372631+00:00 {"elapsed": 1183.2, "memory_pct": 73.24, "cpu_pct": 105.78, "project_cpu_pct": 107.03}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.53%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"40.4MB / 4.11MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"56.2kB / 1.68MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"108.75%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.29%","MemUsage":"2.199GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"119MB / 242MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.79%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"250MB / 37.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"543MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.27GB","CPUPerc":"3.17%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"473MB / 845MB","PIDs":"90"}
{"BlockIO":"247MB / 468MB","CPUPerc":"0.82%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"387MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"634kB / 379kB","PIDs":"64"}
{"BlockIO":"57.3MB / 629MB","CPUPerc":"0.17%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.31MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.2MB / 44.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:27:41.247855+00:00 {"elapsed": 1195.3, "memory_pct": 73.29, "cpu_pct": 108.75, "project_cpu_pct": 114.64}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"41.5MB / 4.18MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.16%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"57.3kB / 1.73MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"104.89%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.41%","MemUsage":"2.202GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"120MB / 245MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.05%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"251MB / 37.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"543MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.29GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.73%","MemUsage":"606.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"475MB / 845MB","PIDs":"90"}
{"BlockIO":"247MB / 468MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"388MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"635kB / 379kB","PIDs":"64"}
{"BlockIO":"57.3MB / 633MB","CPUPerc":"0.17%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.98%","MemUsage":"77.39MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.3MB / 44.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:27:53.318074+00:00 {"elapsed": 1207.2, "memory_pct": 73.41, "cpu_pct": 104.89, "project_cpu_pct": 106.24}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"1.40%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"42MB / 4.26MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"57.5kB / 1.73MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"105.93%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.48%","MemUsage":"2.204GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"120MB / 246MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"251MB / 37.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.28%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"543MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.67%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.3GB","CPUPerc":"7.99%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.75%","MemUsage":"606.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"475MB / 845MB","PIDs":"90"}
{"BlockIO":"247MB / 469MB","CPUPerc":"1.40%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"389MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"635kB / 379kB","PIDs":"64"}
{"BlockIO":"57.3MB / 635MB","CPUPerc":"0.59%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.98%","MemUsage":"77.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.3MB / 44.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:28:05.378629+00:00 {"elapsed": 1219.3, "memory_pct": 73.48, "cpu_pct": 105.93, "project_cpu_pct": 123.56}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1782307,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1785747,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:235175

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|235123|2027-01-01 18:28:02.56957+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 31, "in_progress": 0, "completed": 30, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 348, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798828045232, "latest_ack_timestamp": 1798828045247, "checkpointed_size": 133499, "state_size": 168675, "end_to_end_duration": 15, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-348", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 5917554, "read-bytes-complete": true, "write-bytes": 2846025, "write-bytes-complete": true, "read-records": 11408, "read-records-complete": true, "write-records": 2852, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 1468983, "accumulated-busy-time": 6405.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1475907, "accumulated-busy-time": 106.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 2855033, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2852, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1460777, "accumulated-busy-time": 15250.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 963, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1475405, "accumulated-busy-time": 623.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 963, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1475789, "accumulated-busy-time": 189.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 963, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1475414, "accumulated-busy-time": 611.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 963, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1475778, "accumulated-busy-time": 197.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 31, "in_progress": 0, "completed": 30, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 330, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798828042472, "latest_ack_timestamp": 1798828043897, "checkpointed_size": 251718, "state_size": 693329, "end_to_end_duration": 1425, "alignment_buffered": 0, "processed_data": 387836, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-330", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478499, "accumulated-busy-time": 251.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478581, "accumulated-busy-time": 163.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478572, "accumulated-busy-time": 170.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478555, "accumulated-busy-time": 184.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478519, "accumulated-busy-time": 227.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478580, "accumulated-busy-time": 164.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478545, "accumulated-busy-time": 202.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478530, "accumulated-busy-time": 218.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 1780878, "read-bytes-complete": true, "write-bytes": 3468826, "write-bytes-complete": true, "read-records": 3432, "read-records-complete": true, "write-records": 3432, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1472261, "accumulated-busy-time": 6480.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478593, "accumulated-busy-time": 153.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2862, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478458, "accumulated-busy-time": 392.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2862, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478452, "accumulated-busy-time": 392.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 1908, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478237, "accumulated-busy-time": 678.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 3816, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478504, "accumulated-busy-time": 360.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 2862, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1478513, "accumulated-busy-time": 353.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 3477756, "read-bytes-complete": true, "write-bytes": 69601132, "write-bytes-complete": true, "read-records": 3432, "read-records-complete": true, "write-records": 12408, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1434097, "accumulated-busy-time": 44712.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 69619940, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 12408, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1207785, "accumulated-busy-time": 271080.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221600"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "189338816"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.1"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1489076 java
  831 433228 python3
 1142 410416 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:27:28,000 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16633 next_offset=234811 write_ms=126
2027-01-01 18:27:38,498 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16645 next_offset=234875 write_ms=338
2027-01-01 18:27:46,687 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16591 next_offset=234939 write_ms=293
2027-01-01 18:27:54,802 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29782 next_offset=235059 write_ms=370
2027-01-01 18:28:02,570 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16654 next_offset=235123 write_ms=281

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4212 latest= 2027-01-01T18:25:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"1.05%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"42.9MB / 4.34MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.16%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"57.9kB / 1.74MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"106.99%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.47%","MemUsage":"2.204GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"120MB / 249MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"252MB / 37.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 837MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"182"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.31GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.73%","MemUsage":"606.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"476MB / 845MB","PIDs":"90"}
{"BlockIO":"247MB / 470MB","CPUPerc":"0.60%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"389MB / 1.51GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"635kB / 379kB","PIDs":"64"}
{"BlockIO":"57.3MB / 637MB","CPUPerc":"1.76%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.98%","MemUsage":"77.54MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.4MB / 44.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:28:18.755745+00:00 {"elapsed": 1232.6, "memory_pct": 73.47, "cpu_pct": 106.99, "project_cpu_pct": 111.08999999999999}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.29%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"43.6MB / 4.39MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"58.6kB / 1.78MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"128.18%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.63%","MemUsage":"2.209GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"120MB / 251MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.44%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"253MB / 37.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.44%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"182"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.32GB","CPUPerc":"19.22%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.73%","MemUsage":"606.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"477MB / 845MB","PIDs":"90"}
{"BlockIO":"247MB / 471MB","CPUPerc":"2.68%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"390MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"636kB / 379kB","PIDs":"64"}
{"BlockIO":"57.3MB / 639MB","CPUPerc":"0.88%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.98%","MemUsage":"77.52MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.5MB / 44.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:28:30.237444+00:00 {"elapsed": 1244.7, "memory_pct": 73.63, "cpu_pct": 128.18, "project_cpu_pct": 160.36}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"44.5MB / 4.45MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"59kB / 1.79MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"105.50%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.54%","MemUsage":"2.206GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"120MB / 253MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"254MB / 37.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"182"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.04%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.56MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.34GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"479MB / 845MB","PIDs":"91"}
{"BlockIO":"247MB / 472MB","CPUPerc":"0.44%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"391MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"636kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 640MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.98%","MemUsage":"77.54MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.5MB / 44.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:28:42.256424+00:00 {"elapsed": 1256.2, "memory_pct": 73.54, "cpu_pct": 105.5, "project_cpu_pct": 106.63}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"3.77%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.35MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"45.2MB / 4.52MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.52MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"59.2kB / 1.79MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"122.02%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.49%","MemUsage":"2.205GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"121MB / 255MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"6.35%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"254MB / 38.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.33%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"182"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.35GB","CPUPerc":"23.07%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"480MB / 845MB","PIDs":"91"}
{"BlockIO":"247MB / 473MB","CPUPerc":"3.50%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"392MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"636kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 642MB","CPUPerc":"1.09%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"77.16MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.6MB / 44.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:28:54.324416+00:00 {"elapsed": 1268.2, "memory_pct": 73.49, "cpu_pct": 122.02, "project_cpu_pct": 160.39}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.17MB / 7.73MB","CPUPerc":"0.05%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.35MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"45.5MB / 4.57MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.62%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.77MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"60.1kB / 1.84MB","PIDs":"2"}
{"BlockIO":"43.3MB / 148MB","CPUPerc":"108.95%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.55%","MemUsage":"2.206GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"121MB / 256MB","PIDs":"406"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"255MB / 38.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.25%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"182"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.59%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.58MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.36GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"480MB / 845MB","PIDs":"91"}
{"BlockIO":"247MB / 473MB","CPUPerc":"0.39%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"393MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"636kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 642MB","CPUPerc":"0.20%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.97%","MemUsage":"76.88MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.6MB / 44.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:29:06.390712+00:00 {"elapsed": 1280.3, "memory_pct": 73.55, "cpu_pct": 108.95, "project_cpu_pct": 114.26}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1843285,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1846725,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:235691

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|235691|2027-01-01 18:29:06.824996+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"3.78%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"46.5MB / 4.67MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"60.3kB / 1.84MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"105.34%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.59%","MemUsage":"2.208GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"121MB / 258MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"256MB / 38.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.30%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.38GB","CPUPerc":"0.14%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"482MB / 845MB","PIDs":"91"}
{"BlockIO":"247MB / 475MB","CPUPerc":"31.63%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"394MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.1MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"637kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 644MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.63MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.7MB / 44.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:29:19.385562+00:00 {"elapsed": 1293.2, "memory_pct": 73.59, "cpu_pct": 105.34, "project_cpu_pct": 141.47}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"46.9MB / 4.73MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"60.7kB / 1.85MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"107.21%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.99%","MemUsage":"2.19GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"121MB / 260MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"256MB / 38.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"544MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.38GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"482MB / 846MB","PIDs":"91"}
{"BlockIO":"247MB / 475MB","CPUPerc":"1.19%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"394MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"637kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 645MB","CPUPerc":"0.17%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.64MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.8MB / 44.5MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:29:31.248783+00:00 {"elapsed": 1305.3, "memory_pct": 72.99, "cpu_pct": 107.21, "project_cpu_pct": 109.25999999999999}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"47.5MB / 4.79MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"60.9kB / 1.85MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"106.90%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.97%","MemUsage":"2.189GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"121MB / 261MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"8.26%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"257MB / 38.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.4GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"483MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 475MB","CPUPerc":"84.13%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.15%","MemUsage":"567.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"395MB / 1.52GB","PIDs":"104"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"637kB / 380kB","PIDs":"64"}
{"BlockIO":"57.3MB / 646MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.67MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.8MB / 44.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:29:43.320115+00:00 {"elapsed": 1317.2, "memory_pct": 72.97, "cpu_pct": 106.9, "project_cpu_pct": 199.94}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"48.2MB / 4.88MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.05%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"61.8kB / 1.9MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"107.14%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.09%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"122MB / 263MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.09%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"258MB / 38.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.41GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.74%","MemUsage":"606.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"484MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 476MB","CPUPerc":"0.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"396MB / 1.52GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"638kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 648MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.77MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"45.9MB / 44.6MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:29:55.405037+00:00 {"elapsed": 1329.3, "memory_pct": 73.09, "cpu_pct": 107.14, "project_cpu_pct": 108.22}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"48.9MB / 4.94MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"62kB / 1.9MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"106.76%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.01%","MemUsage":"2.19GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"122MB / 265MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.36%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"258MB / 38.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.51%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.58MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.42GB","CPUPerc":"16.15%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.68%","MemUsage":"635.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"485MB / 846MB","PIDs":"92"}
{"BlockIO":"247MB / 477MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"397MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"638kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 649MB","CPUPerc":"0.20%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.87MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46MB / 44.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:30:07.474075+00:00 {"elapsed": 1341.3, "memory_pct": 73.01, "cpu_pct": 106.76, "project_cpu_pct": 128.83}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1904387,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1907827,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:236315

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|236251|2027-01-01 18:30:02.655708+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"49.2MB / 5MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"62.4kB / 1.91MB","PIDs":"2"}
{"BlockIO":"43.3MB / 149MB","CPUPerc":"107.61%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"122MB / 266MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"259MB / 38.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.43GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.75%","MemUsage":"606.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"486MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 478MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"397MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"638kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 650MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.88MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46MB / 44.7MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:30:20.250409+00:00 {"elapsed": 1354.3, "memory_pct": 73.06, "cpu_pct": 107.61, "project_cpu_pct": 108.81}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"1.81%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"50.3MB / 5.07MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"63.1kB / 1.95MB","PIDs":"2"}
{"BlockIO":"43.3MB / 150MB","CPUPerc":"115.99%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.38%","MemUsage":"2.202GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"122MB / 269MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.98%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"260MB / 39MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.39%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.40%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.14%","MemUsage":"90.16MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"3"}
{"BlockIO":"297MB / 5.45GB","CPUPerc":"10.31%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.75%","MemUsage":"606.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"487MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 479MB","CPUPerc":"1.63%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"398MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"638kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 652MB","CPUPerc":"0.72%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.16MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.1MB / 44.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:30:32.280390+00:00 {"elapsed": 1366.2, "memory_pct": 73.38, "cpu_pct": 115.99, "project_cpu_pct": 137.34}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"50.7MB / 5.15MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"63.5kB / 1.96MB","PIDs":"2"}
{"BlockIO":"43.3MB / 150MB","CPUPerc":"107.78%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.38%","MemUsage":"2.201GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"122MB / 270MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"260MB / 39.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.28%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.56%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.46GB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.75%","MemUsage":"606.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"488MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 479MB","CPUPerc":"0.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"399MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"639kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 652MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.95MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.1MB / 44.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:30:44.346110+00:00 {"elapsed": 1378.2, "memory_pct": 73.38, "cpu_pct": 107.78, "project_cpu_pct": 112.55}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"51.5MB / 5.2MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.04%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"63.7kB / 1.96MB","PIDs":"2"}
{"BlockIO":"43.3MB / 150MB","CPUPerc":"104.69%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.16%","MemUsage":"2.195GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"123MB / 272MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.24%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"261MB / 39.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.03%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.47GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.75%","MemUsage":"606.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"489MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 480MB","CPUPerc":"0.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"400MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"639kB / 381kB","PIDs":"64"}
{"BlockIO":"57.3MB / 654MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.96MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.2MB / 44.8MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:30:56.413720+00:00 {"elapsed": 1390.3, "memory_pct": 73.16, "cpu_pct": 104.69, "project_cpu_pct": 105.84}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"1.90%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"52MB / 5.27MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.07%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.45MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"64.6kB / 2MB","PIDs":"2"}
{"BlockIO":"43.3MB / 150MB","CPUPerc":"110.76%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.42%","MemUsage":"2.203GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"123MB / 273MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"3.19%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"262MB / 39.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.60%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.48GB","CPUPerc":"11.58%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.76%","MemUsage":"607.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"490MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 481MB","CPUPerc":"2.08%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"400MB / 1.53GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"639kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 654MB","CPUPerc":"0.78%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.98MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.2MB / 44.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:31:08.488466+00:00 {"elapsed": 1402.4, "memory_pct": 73.42, "cpu_pct": 110.76, "project_cpu_pct": 134.31}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":1965405,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":1968845,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:236876

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|236819|2027-01-01 18:31:06.715544+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.10%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"53.1MB / 5.35MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.31%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"65kB / 2.01MB","PIDs":"2"}
{"BlockIO":"43.3MB / 150MB","CPUPerc":"106.92%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.37%","MemUsage":"2.201GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"123MB / 276MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.19%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"263MB / 39.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 838MB","CPUPerc":"0.38%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"545MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.5GB","CPUPerc":"0.16%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.76%","MemUsage":"606.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"492MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 482MB","CPUPerc":"71.33%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.16%","MemUsage":"568.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"402MB / 1.54GB","PIDs":"109"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"640kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 656MB","CPUPerc":"2.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.52MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.3MB / 44.9MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:31:21.311669+00:00 {"elapsed": 1415.4, "memory_pct": 73.37, "cpu_pct": 106.92, "project_cpu_pct": 181.52}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"53.5MB / 5.41MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"65.2kB / 2.02MB","PIDs":"2"}
{"BlockIO":"43.3MB / 151MB","CPUPerc":"111.97%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.34%","MemUsage":"2.2GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"123MB / 277MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"1.38%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"263MB / 39.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.46%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.57%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.51GB","CPUPerc":"5.44%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.77%","MemUsage":"607.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"492MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 483MB","CPUPerc":"68.94%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.16%","MemUsage":"568.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"402MB / 1.54GB","PIDs":"104"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"640kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 657MB","CPUPerc":"0.43%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"63.04MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.4MB / 45MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:31:33.379803+00:00 {"elapsed": 1427.3, "memory_pct": 73.34, "cpu_pct": 111.97, "project_cpu_pct": 192.39}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.37MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"54.3MB / 5.47MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.66%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.45MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"66.1kB / 2.06MB","PIDs":"2"}
{"BlockIO":"43.3MB / 151MB","CPUPerc":"107.37%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.38%","MemUsage":"2.201GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"123MB / 279MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"264MB / 39.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"1.22%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.52GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.76%","MemUsage":"607MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"493MB / 846MB","PIDs":"90"}
{"BlockIO":"247MB / 483MB","CPUPerc":"46.88%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"403MB / 1.54GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"640kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 659MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.1MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.4MB / 45MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:31:45.448337+00:00 {"elapsed": 1439.3, "memory_pct": 73.38, "cpu_pct": 107.37, "project_cpu_pct": 156.58}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"1.43%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.38MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"55.1MB / 5.56MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.45MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"66.3kB / 2.06MB","PIDs":"2"}
{"BlockIO":"43.3MB / 151MB","CPUPerc":"112.74%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.59%","MemUsage":"2.208GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"124MB / 282MB","PIDs":"404"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"2.30%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"265MB / 39.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.53GB","CPUPerc":"8.79%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.77%","MemUsage":"607.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"495MB / 847MB","PIDs":"90"}
{"BlockIO":"247MB / 484MB","CPUPerc":"1.77%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.19%","MemUsage":"491.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"404MB / 1.54GB","PIDs":"84"}
{"BlockIO":"64.7MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.51%","MemUsage":"120.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"641kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 662MB","CPUPerc":"0.42%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.18MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.5MB / 45MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:31:57.513035+00:00 {"elapsed": 1451.4, "memory_pct": 73.59, "cpu_pct": 112.74, "project_cpu_pct": 127.88}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.11%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.38MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"55.8MB / 5.61MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.18%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.45MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"66.7kB / 2.07MB","PIDs":"2"}
{"BlockIO":"43.3MB / 151MB","CPUPerc":"108.95%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.38%","MemUsage":"2.201GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"124MB / 283MB","PIDs":"405"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"266MB / 39.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.38%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.55GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.76%","MemUsage":"607.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"496MB / 847MB","PIDs":"90"}
{"BlockIO":"247MB / 485MB","CPUPerc":"2.09%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"405MB / 1.54GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"641kB / 382kB","PIDs":"64"}
{"BlockIO":"57.3MB / 664MB","CPUPerc":"0.06%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.6MB / 45.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:43:36.057912+00:00 {"elapsed": 1463.4, "memory_pct": 73.38, "cpu_pct": 108.95, "project_cpu_pct": 112.07000000000001}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":2026597,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":2030037,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:237443

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|237379|2027-01-01 18:32:02.736641+00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"2.14%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.39MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"56.6MB / 5.69MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.45MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"66.9kB / 2.08MB","PIDs":"2"}
{"BlockIO":"43.3MB / 151MB","CPUPerc":"112.26%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.39%","MemUsage":"2.202GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"124MB / 286MB","PIDs":"403"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.50%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"267MB / 40.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"2.11%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"180"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.56GB","CPUPerc":"0.67%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.77%","MemUsage":"607.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"497MB / 847MB","PIDs":"90"}
{"BlockIO":"247MB / 486MB","CPUPerc":"0.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"492MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"406MB / 1.54GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"641kB / 383kB","PIDs":"64"}
{"BlockIO":"57.3MB / 667MB","CPUPerc":"1.64%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.80%","MemUsage":"63.56MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.6MB / 45.1MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:43:49.065468+00:00 {"elapsed": 1476.6, "memory_pct": 73.39, "cpu_pct": 112.26, "project_cpu_pct": 120.04}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.07%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.13%","MemUsage":"62.4MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"57.4MB / 5.75MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.17%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.46MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"68.4kB / 2.12MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"107.63%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.34%","MemUsage":"2.2GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"124MB / 288MB","PIDs":"402"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"267MB / 40.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.34%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"177"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.57GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.77%","MemUsage":"607.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"498MB / 847MB","PIDs":"90"}
{"BlockIO":"247MB / 487MB","CPUPerc":"0.55%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"407MB / 1.54GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.2MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"641kB / 383kB","PIDs":"64"}
{"BlockIO":"57.3MB / 691MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"63.94MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.7MB / 45.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:44:01.138520+00:00 {"elapsed": 1488.6, "memory_pct": 73.34, "cpu_pct": 107.63, "project_cpu_pct": 109.06}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"2.63%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"58.2MB / 5.84MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.09%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.46MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"68.6kB / 2.12MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"123.51%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.11%","MemUsage":"2.193GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"125MB / 290MB","PIDs":"400"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"4.21%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.77MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"268MB / 40.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.31%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"177"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.59GB","CPUPerc":"15.43%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.77%","MemUsage":"607.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"499MB / 847MB","PIDs":"90"}
{"BlockIO":"247MB / 487MB","CPUPerc":"2.23%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"492.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"408MB / 1.55GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"642kB / 383kB","PIDs":"64"}
{"BlockIO":"57.3MB / 692MB","CPUPerc":"0.53%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"63.93MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.7MB / 45.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:44:13.211550+00:00 {"elapsed": 1500.7, "memory_pct": 73.11, "cpu_pct": 123.51, "project_cpu_pct": 149.03}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"0.06%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"58.6MB / 5.88MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.20%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.44MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"69.2kB / 2.13MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"106.56%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.06%","MemUsage":"2.192GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"125MB / 291MB","PIDs":"399"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.79MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"269MB / 40.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.32%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"174"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.59GB","CPUPerc":"1.78%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.98%","MemUsage":"613.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"500MB / 847MB","PIDs":"92"}
{"BlockIO":"247MB / 489MB","CPUPerc":"0.56%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"408MB / 1.55GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.2MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"642kB / 383kB","PIDs":"64"}
{"BlockIO":"57.3MB / 694MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"63.97MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.8MB / 45.2MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:51:57.698575+00:00 {"elapsed": 1512.8, "memory_pct": 73.06, "cpu_pct": 106.56, "project_cpu_pct": 109.65}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"3.19MB / 7.73MB","CPUPerc":"2.69%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.12%","MemUsage":"62.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"59.2MB / 5.96MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.06%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.47MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"70kB / 2.17MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"125.55%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.32%","MemUsage":"2.23GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"125MB / 292MB","PIDs":"398"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"4.33%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.8MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"269MB / 40.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.40%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.56%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"546MB / 478MB","PIDs":"174"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"3.64%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.61GB","CPUPerc":"16.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.70%","MemUsage":"636MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"501MB / 847MB","PIDs":"92"}
{"BlockIO":"247MB / 490MB","CPUPerc":"2.72%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"409MB / 1.55GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.3MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"642kB / 383kB","PIDs":"64"}
{"BlockIO":"57.3MB / 695MB","CPUPerc":"0.97%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"64MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.9MB / 45.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:52:09.778880+00:00 {"elapsed": 1524.2, "memory_pct": 74.32, "cpu_pct": 125.55, "project_cpu_pct": 156.49}

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":3226680,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":3230120,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:238029

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|237947|2027-01-01 18:52:04.877932+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 36, "in_progress": 0, "completed": 35, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 353, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798828345235, "latest_ack_timestamp": 1798828345253, "checkpointed_size": 138063, "state_size": 161103, "end_to_end_duration": 18, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-353", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 6340955, "read-bytes-complete": true, "write-bytes": 3032521, "write-bytes-complete": true, "read-records": 12224, "read-records-complete": true, "write-records": 3056, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 1773484, "accumulated-busy-time": 7061.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1781102, "accumulated-busy-time": 69.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 3059731, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 3056, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1763166, "accumulated-busy-time": 18018.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 1153, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1780907, "accumulated-busy-time": 278.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 1153, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1780811, "accumulated-busy-time": 324.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 1153, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1780920, "accumulated-busy-time": 263.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 1153, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1780824, "accumulated-busy-time": 308.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 36, "in_progress": 0, "completed": 35, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 335, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798828342470, "latest_ack_timestamp": 1798828342558, "checkpointed_size": 556203, "state_size": 658099, "end_to_end_duration": 88, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-335", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783806, "accumulated-busy-time": 101.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783750, "accumulated-busy-time": 151.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783815, "accumulated-busy-time": 84.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783742, "accumulated-busy-time": 153.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783775, "accumulated-busy-time": 129.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783824, "accumulated-busy-time": 277.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783727, "accumulated-busy-time": 178.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783809, "accumulated-busy-time": 96.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 2204279, "read-bytes-complete": true, "write-bytes": 4295269, "write-bytes-complete": true, "read-records": 4248, "read-records-complete": true, "write-records": 4248, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1774599, "accumulated-busy-time": 9300.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783751, "accumulated-busy-time": 152.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 3432, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783694, "accumulated-busy-time": 314.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 3432, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783696, "accumulated-busy-time": 305.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 2288, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783675, "accumulated-busy-time": 398.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 4576, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783732, "accumulated-busy-time": 289.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 3432, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1783730, "accumulated-busy-time": 293.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 4304584, "read-bytes-complete": true, "write-bytes": 86152411, "write-bytes-complete": true, "read-records": 4248, "read-records-complete": true, "write-records": 15288, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1729379, "accumulated-busy-time": 54588.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 86171964, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 15288, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 1447045, "accumulated-busy-time": 336977.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221602"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "303404576"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.0"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1520200 java
  831 430020 python3
 1142 410632 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:51:56,086 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 15000.0 ms
2027-01-01 18:51:56,087 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 18:51:56,087 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-01 18:51:58,432 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16597 next_offset=237883 write_ms=342
2027-01-01 18:52:04,878 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16426 next_offset=237947 write_ms=248

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
market_window_rows= 4250 latest= 2027-01-01T18:45:00+00:00

exit_code=0
```

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"6.34MB / 7.73MB","CPUPerc":"3.87%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.51%","MemUsage":"65.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"60.4MB / 6.07MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.10%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.47MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"70.4kB / 2.18MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"125.12%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.96%","MemUsage":"2.219GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"125MB / 296MB","PIDs":"398"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"5.56%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.79MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"270MB / 40.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.78%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.27%","MemUsage":"1.148GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"547MB / 478MB","PIDs":"176"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.63GB","CPUPerc":"56.18%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"19.80%","MemUsage":"608.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"502MB / 847MB","PIDs":"91"}
{"BlockIO":"247MB / 491MB","CPUPerc":"3.60%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"492.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"410MB / 1.55GB","PIDs":"84"}
{"BlockIO":"64.8MB / 10.3MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"643kB / 384kB","PIDs":"64"}
{"BlockIO":"57.3MB / 697MB","CPUPerc":"0.16%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"64.03MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"46.9MB / 45.3MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:52:23.220507+00:00 {"elapsed": 1537.6, "memory_pct": 73.96, "cpu_pct": 125.12, "project_cpu_pct": 195.49}

### UTC discontinuity during the soak

Between samples at 18:31:57Z (elapsed 1451.4s) and 18:43:36Z (elapsed 1463.4s), wall UTC jumped by about 11 minutes while the monotonic timer advanced 12 seconds. Host suspension or clock adjustment is suspected, not established. Therefore the run must not be described as uninterrupted wall-clock steady load. The controller will still complete 1800 monotonic seconds.

Checks performed:
```sh
docker inspect pms-engine-application-lakehouse-consumer-1 --format 'state={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}'
docker logs --tail 8 pms-engine-application-lakehouse-consumer-1
date -u
curl -sSI --max-time 10 https://s3.eu-west-1.amazonaws.com
```
Observed: consumer running, exit=0, oom=false. At 18:43:53Z its Kafka fetch timed out with RequestTimedOutError, reconnected automatically, and persisted 120 records at 18:44:01Z to offset 237691, then 64 at 18:44:09Z to 237755. Host UTC was 18:44:10 and public AWS Date 18:44:11. No RequestTimeTooSkewed was observed in this check. Memory stayed near 73.4% across the discontinuity.

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"6.34MB / 7.73MB","CPUPerc":"0.48%","Container":"965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef","ID":"965fcd87f2e5","MemPerc":"8.51%","MemUsage":"65.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"60.8MB / 6.11MB","PIDs":"1"}
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.08%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.46MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"70.6kB / 2.19MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"109.70%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"73.92%","MemUsage":"2.218GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"125MB / 297MB","PIDs":"398"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.76%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.79MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"271MB / 40.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"1.22%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.27%","MemUsage":"1.148GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"547MB / 478MB","PIDs":"176"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.63GB","CPUPerc":"19.36%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.72%","MemUsage":"636.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"503MB / 848MB","PIDs":"93"}
{"BlockIO":"247MB / 491MB","CPUPerc":"21.12%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.66%","MemUsage":"528.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"410MB / 1.55GB","PIDs":"100"}
{"BlockIO":"64.8MB / 10.3MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"643kB / 384kB","PIDs":"64"}
{"BlockIO":"57.3MB / 698MB","CPUPerc":"1.77%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"64.05MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47MB / 45.4MB","PIDs":"8"}

exit_code=0
```

2027-01-01T18:52:35.287400+00:00 {"elapsed": 1549.7, "memory_pct": 73.92, "cpu_pct": 109.7, "project_cpu_pct": 154.6}

```sh
docker stats --no-stream --format '{{json .}}'
```

```text
{"BlockIO":"73.7kB / 8.64MB","CPUPerc":"0.11%","Container":"6a14db75cc7261dc4ce3771b57eb6c663c5c7ab51ad186fd4b32c23887dcd45e","ID":"6a14db75cc72","MemPerc":"0.55%","MemUsage":"43.51MiB / 7.75GiB","Name":"pms-memory-soak-market","NetIO":"71.5kB / 2.23MB","PIDs":"2"}
{"BlockIO":"43.3MB / 152MB","CPUPerc":"124.29%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.07%","MemUsage":"2.222GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"126MB / 298MB","PIDs":"398"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.79MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"271MB / 40.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.26MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 839MB","CPUPerc":"0.59%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.27%","MemUsage":"1.148GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"547MB / 478MB","PIDs":"176"}
{"BlockIO":"39MB / 33.9MB","CPUPerc":"0.11%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"841MB / 156MB","PIDs":"2"}
{"BlockIO":"297MB / 5.64GB","CPUPerc":"10.49%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.72%","MemUsage":"636.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"503MB / 848MB","PIDs":"93"}
{"BlockIO":"247MB / 492MB","CPUPerc":"72.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.16%","MemUsage":"568.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"411MB / 1.55GB","PIDs":"109"}
{"BlockIO":"64.8MB / 10.3MB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"643kB / 384kB","PIDs":"64"}
{"BlockIO":"57.3MB / 699MB","CPUPerc":"2.28%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.79%","MemUsage":"62.41MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47MB / 45.4MB","PIDs":"7"}

exit_code=0
```

```sh
docker stop --timeout 5 pms-memory-soak-market
```

```text
pms-memory-soak-market

exit_code=0
```

2027-01-01T19:09:23.025219+00:00 Result: stopped: TaskManager or Bronze consumer is not running

2027-01-01T19:09:23.025503+00:00 {"samples": 128, "last_elapsed": 1549.7, "memory_min": 71.09, "memory_max": 74.32, "memory_final": 73.92, "cpu_max": 128.18}

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:238443

exit_code=0
```

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|238259|2027-01-01 18:52:36.975977+00

exit_code=0
```

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

Standard input:
```python
import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))

```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 37, "in_progress": 0, "completed": 36, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 354, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798829544697, "latest_ack_timestamp": 1798829544712, "checkpointed_size": 138649, "state_size": 165939, "end_to_end_duration": 15, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-354", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "metrics": {"read-bytes": 6764381, "read-bytes-complete": true, "write-bytes": 3251776, "write-bytes-complete": true, "read-records": 13040, "read-records-complete": true, "write-records": 3260, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 3216588, "accumulated-busy-time": 8352.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3225445, "accumulated-busy-time": 120.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "metrics": {"read-bytes": 3264420, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 3260, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 2518041, "accumulated-busy-time": 707538.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "metrics": {"read-bytes": 1343, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3224950, "accumulated-busy-time": 630.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 1343, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3225244, "accumulated-busy-time": 286.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "metrics": {"read-bytes": 1343, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3224958, "accumulated-busy-time": 619.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "metrics": {"read-bytes": 1343, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3225257, "accumulated-busy-time": 270.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "counts": {"restored": 1, "total": 37, "in_progress": 0, "completed": 36, "failed": 1}, "latest": {"completed": {"className": "completed", "id": 336, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798829541934, "latest_ack_timestamp": 1798829543545, "checkpointed_size": 259777, "state_size": 678551, "end_to_end_duration": 1611, "alignment_buffered": 0, "processed_data": 322799, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-336", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228040, "accumulated-busy-time": 261.0}}, {"name": "Source: apartment-segments -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228045, "accumulated-busy-time": 250.0}}, {"name": "Source: pricing-strategies -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228048, "accumulated-busy-time": 246.0}}, {"name": "Source: cost-definitions -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228064, "accumulated-busy-time": 226.0}}, {"name": "Source: cost-allocation-rules -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228057, "accumulated-busy-time": 241.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228049, "accumulated-busy-time": 246.0}}, {"name": "Source: company-cost-occurrences -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228056, "accumulated-busy-time": 243.0}}, {"name": "Source: owner-contracts -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228068, "accumulated-busy-time": 231.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 2627705, "read-bytes-complete": true, "write-bytes": 5114321, "write-bytes-complete": true, "read-records": 5064, "read-records-complete": true, "write-records": 5064, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3214671, "accumulated-busy-time": 13622.0}}, {"name": "Source: manual-overrides -> Map", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228048, "accumulated-busy-time": 250.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 4002, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3227856, "accumulated-busy-time": 546.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 4002, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3227839, "accumulated-busy-time": 556.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "metrics": {"read-bytes": 2668, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3228096, "accumulated-busy-time": 371.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 5336, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3227891, "accumulated-busy-time": 525.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "metrics": {"read-bytes": 4002, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 3227893, "accumulated-busy-time": 525.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "metrics": {"read-bytes": 5131388, "read-bytes-complete": true, "write-bytes": 102498923, "write-bytes-complete": true, "read-records": 5064, "read-records-complete": true, "write-records": 18168, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 2477597, "accumulated-busy-time": 750764.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "metrics": {"read-bytes": 102532385, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 18168, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 2823374, "accumulated-busy-time": 405042.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "150221602"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "80716600"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.06666666666666667"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1508208 java
  831 438144 python3
 1142 410632 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

```sh
docker logs --tail 5 pms-engine-application-lakehouse-consumer-1
```

```text
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/app/.venv/lib/python3.11/site-packages/botocore/client.py", line 1147, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.exceptions.ClientError: An error occurred (RequestTimeTooSkewed) when calling the PutObject operation: The difference between the request time and the current time is too large.

exit_code=0
```

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

Standard input:
```python
import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)

```

```text
Error response from daemon: container 965fcd87f2e5055930e952f7d6b17dc86b100f7890f0a79d2a1915a5396806ef is not running

exit_code=1
```

### 2027-01-01T19:44:09.203268+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:238443

exit_code=0
```

### 2027-01-01T19:44:09.303954+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|238443|2027-01-01 19:27:34.980442+00

exit_code=0
```

### 2027-01-01T19:44:09.342168+00:00

```sh
docker logs --tail 8 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 19:27:29,540 INFO Found credentials in environment variables.
2027-01-01 19:27:29,575 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=238259 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions
2027-01-01 19:27:34,981 INFO Bronze batch persisted; records=184 objects=1 compressed_bytes=44602 next_offset=238443 write_ms=336
2027-01-01 19:44:06,260 WARNING <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]> timed out after 15000.0 ms. Closing connection.
2027-01-01 19:44:06,260 ERROR <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. [Error 7] RequestTimedOutError: Request timed out after 15000.0 ms
2027-01-01 19:44:06,260 ERROR Fetch to node 1 failed: [Error 7] RequestTimedOutError: Request timed out after 15000.0 ms
2027-01-01 19:44:06,260 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 19:44:06,260 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.

exit_code=0
```

### 2027-01-01T19:44:10.781600+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1
```

```text
pms-engine-application-flink-taskmanager-1 104.97% 2.22GiB / 3GiB 74.00%

exit_code=0
```

## Result and limitations

Invocation:
```sh
python3 scripts/measure_flink_soak.py --seconds 1800
```

The controller captured **128 resource samples**, ending at monotonic elapsed **1549.7 seconds (25m 50s)** before the next iteration detected that Bronze was no longer running. It automatically stopped `pms-memory-soak-market`. This run did not complete its requested 30-minute duration.

TaskManager memory ranged **71.09–74.32%**, a span of **3.23 percentage points (about 99 MiB of a 3-GiB limit)**. The last automatic sample was 73.92%; a later recovery check was 74.00%. Neither 75% warning nor 80% memory stop was reached in the recorded samples. TaskManager CPU peaked at 128.18% in the automatic samples (about 1.28 cores). Sampling can miss transient peaks. Memory rose initially, then fluctuated near 73–74%; these observations alone do not prove a permanent plateau or exclude long-term growth.

Both Flink jobs remained RUNNING (17/17 and 7/7 tasks) at the post-stop check. Their checkpoint counts and data counters are captured above. Market-window output advanced during the run, including to 18:45Z after UTC discontinuities. No reservation simulator was enabled, so booking/cancellation branches were not load-tested.

The environment experienced multiple large UTC discontinuities while monotonic elapsed time advanced much less. The first documented jump was 18:31:57Z -> 18:43:36Z over roughly 12 monotonic seconds; another was 18:44:13Z -> 18:51:57Z. Later checks also jumped in wall time. Host suspension or clock adjustment is suspected, but the cause is not established. Therefore neither the UTC wall duration nor the monotonic duration should be described as uninterrupted steady load.

Bronze exited with **RequestTimeTooSkewed** on S3 PutObject at 18:52:46Z, exit code 1, OOMKilled=false. Kafka timeouts also occurred around the discontinuities. The controller's next check detected the missing sink and stopped the producer. This is the reason for the stop, not the memory threshold. Both Flink jobs survived.

Recovery used the existing personal-account role and fresh temporary credentials, preserving the existing `pms-price-history-bronze-v1` checkpoint and batch 1500. The exact launcher command and output are also recorded in [the memory investigation log](2027-01-01-flink-memory-investigation.md). The sink resumed from 238259, persisted **184 records** in one object (44602 compressed bytes, 336 ms), and Kafka/Bronze both reached **238443**. No offsets were reset and no records were purged. The test producer remains stopped; both Flink jobs and the recovered sink remain active.

**Assessment:** the tuned memory budget shows substantially better headroom than the old 85–86% two-job baseline under the reduced workload. The requested longer end-to-end stability validation remains **incomplete**, because the sink failed and the environment clock was discontinuous. Keep the profile experimental. Repeat a guarded uninterrupted soak in an environment with stable time before accepting long-duration stability; do not conclude that another heap adjustment is required from this sink failure.

## Follow-up: confirmed host suspension

The architect accepts the approximately 25-minute memory sample as sufficient for the demo decision. This does not change the recorded interruption of the end-to-end trial.

Power-management logs now confirm host sleep coinciding with the UTC discontinuities. Times below are local UTC+1: sleep 19:32:04 -> wake 19:43:33 (689 seconds); sleep 19:44:18 -> wake 19:51:54 (456 seconds). These correspond to the 18:32 -> 18:43 and 18:44 -> 18:51 UTC gaps. The cause of those gaps is established as host suspension. The precise S3 request signing time and VM clock offset at rejection were not captured, so a stale in-flight signature versus transient VM-clock skew remains unresolved.

```sh
pmset -g log | rg '^2027-01-01 (19|20):.*(Sleep[[:space:]]|Wake[[:space:]]|DarkWake[[:space:]])' | rg -v 'Assertions|Wake Requests|Client Acks' | head -12
```

```text
2027-01-01 19:32:04 +0100 Sleep               	Entering Sleep state due to 'Idle Sleep':TCPKeepAlive=active Using AC (Charge:100%) 689 secs  
2027-01-01 19:43:33 +0100 DarkWake            	DarkWake from Deep Idle [CDNP] : due to NUB.SPMI0.SW3 nub-spmi0.0x02 nub-spmi-a0.0x25 rtc/Maintenance Using AC (Charge:100%) 45 secs   
2027-01-01 19:44:18 +0100 Sleep               	Entering Sleep state due to 'Maintenance Sleep':TCPKeepAlive=active Using AC (Charge:100%) 456 secs  
2027-01-01 19:51:54 +0100 DarkWake            	DarkWake from Deep Idle [CDNPB] : due to smc.sysState.Wake(0x70070000) wifibt SMC.OutboxNotEmpty nub-spmi-a0.0x25 bluetooth-pcie/ Using AC (Charge:100%) 44 secs   
2027-01-01 19:52:38 +0100 Sleep               	Entering Sleep state due to 'Maintenance Sleep':TCPKeepAlive=active Using AC (Charge:100%) 993 secs  
2027-01-01 20:09:11 +0100 DarkWake            	DarkWake from Deep Idle [CDNPB] : due to NUB.SPMI0.SW3 nub-spmi0.0x02 nub-spmi-a0.0x25 rtc/SleepService Using AC (Charge:100%) 67 secs   
2027-01-01 20:10:18 +0100 Sleep               	Entering Sleep state due to 'Sleep Service Back to Sleep':TCPKeepAlive=active Using AC (Charge:100%) 991 secs  
2027-01-01 20:26:49 +0100 DarkWake            	DarkWake from Deep Idle [CDNPB] : due to NUB.SPMI0.SW3 nub-spmi0.0x02 nub-spmi-a0.0x25 rtc/Maintenance Using AC (Charge:100%) 45 secs   
2027-01-01 20:27:34 +0100 Sleep               	Entering Sleep state due to 'Maintenance Sleep':TCPKeepAlive=active Using AC (Charge:100%) 972 secs  
2027-01-01 20:43:46 +0100 DarkWake            	DarkWake from Deep Idle [CDNPB] : due to NUB.SPMI0.SW3 nub-spmi0.0x02 nub-spmi-a0.0x25 rtc/SleepService Using AC (Charge:100%) 46 secs   
2027-01-01 20:44:32 +0100 Sleep               	Entering Sleep state due to 'Sleep Service Back to Sleep':TCPKeepAlive=active Using AC (Charge:100%) 946 secs  
```

Preventive proposal: run local benchmarks under `caffeinate -i python3 scripts/measure_flink_soak.py --seconds 1800` while leaving the laptop open; retain system automatic time synchronization. Check host/container UTC against a trusted server before resuming after sleep. Harden Bronze with bounded retries that generate a fresh SDK request after a clock check, preserving the batch and advancing its checkpoint only after confirmed writes. Alert and pause production when a sink cannot recover. Restarting a container alone does not correct a shared VM clock. On EC2 use chrony with Amazon Time Sync Service and alert on clock offset.

References: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html ; https://www.docker.com/blog/addressing-time-drift-in-docker-desktop-for-mac/ (historical explanation of VM clock behavior, not proof of a current Docker defect); https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configure-ec2-ntp.html .

No sleep policy or retry implementation was changed during this follow-up investigation.
