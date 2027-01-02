# First-cut demo acceptance

Canonical memory: Docker 3 GiB; heap 512 MiB (128 framework + 384 task); managed 512 MiB; network 96 MiB. Patched Flink runtime and submitter are now the engine defaults. Warning 75%, stop producers 80%. All commands/results below are captured directly; credentials are never dumped.

### 2027-01-02T01:12:42.294274+00:00

```sh
scripts/demo-compose config --services
```

```text
postgres
api
zookeeper
kafka
kafka-connect
connect-init
engine-topics
price-history-projector
checkpoint-init
localstack
flink-jobmanager
flink-taskmanager
flink-submit
payment-replay-mirror
market-kafka-simulator
simulator

exit_code=0
```

### 2027-01-02T01:12:42.392573+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select slot_name,active,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn) from pg_replication_slots; select count(*) from pms.reservation; select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms_platform_cdc|f|118273272
599
pms-price-history-bronze-v1|238443

exit_code=0
```

### 2027-01-02T01:12:43.202374+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -2 --topic payment-events.v1
```

```text
payment-events.v1:0:180

exit_code=0
```

```text
2027-01-02T01:13:07.980553+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"3.74MB / 0B","CPUPerc":"0.06%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"6.89%","MemUsage":"52.95MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"186kB / 146kB","PIDs":"1"}
{"BlockIO":"43.3MB / 174MB","CPUPerc":"105.12%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.26%","MemUsage":"2.228GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"138MB / 328MB","PIDs":"397"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"127.71%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.79MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"273MB / 41.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.23MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"152MB / 853MB","CPUPerc":"0.37%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.66%","MemUsage":"1.16GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"568MB / 482MB","PIDs":"181"}
{"BlockIO":"39.1MB / 54.2MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.00%","MemUsage":"79.55MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"842MB / 157MB","PIDs":"2"}
{"BlockIO":"405MB / 5.65GB","CPUPerc":"9.62%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.32%","MemUsage":"624.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"504MB / 848MB","PIDs":"90"}
{"BlockIO":"248MB / 510MB","CPUPerc":"0.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.20%","MemUsage":"491.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.56GB","PIDs":"84"}
{"BlockIO":"64.8MB / 11.4MB","CPUPerc":"0.10%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.52%","MemUsage":"120.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"702kB / 416kB","PIDs":"64"}
{"BlockIO":"57.5MB / 708MB","CPUPerc":"1.71%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.81%","MemUsage":"63.95MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.6MB / 46.1MB","PIDs":"8"}
```

### 2027-01-02T01:13:18.279853+00:00

```sh
docker start pms-engine-application-kafka-connect-1
```

```text
pms-engine-application-kafka-connect-1

exit_code=0
```

### 2027-01-02T01:13:19.190891+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-payment-replay-mirror-v4
```

```text

Error: Consumer group 'pms-payment-replay-mirror-v4' does not exist.

exit_code=0
```

### 2027-01-02T01:13:20.100299+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic payment-events.v1
```

```text
payment-events.v1:0:180

exit_code=0
```

### 2027-01-02T01:13:20.215912+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select application_name,state from pg_stat_replication;'
```

```text

exit_code=0
```

### 2027-01-02T01:13:20.338228+00:00

```sh
docker exec pms-engine-application-api-1 python -
```

```text

exit_code=0
```

### 2027-01-02T01:13:25.967837+00:00

```sh
node tests/ui.cjs
```

```text
Error: Timed out waiting for UI
    at wait (/Users/morad/Projects/pms-engine-application/tests/ui.cjs:6:107)
    at async /Users/morad/Projects/pms-engine-application/tests/ui.cjs:7:2

exit_code=1
```

```text
2027-01-02T01:13:30.067176+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"3.74MB / 0B","CPUPerc":"0.07%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"6.90%","MemUsage":"52.96MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"193kB / 152kB","PIDs":"1"}
{"BlockIO":"43.3MB / 174MB","CPUPerc":"105.43%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.26%","MemUsage":"2.228GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"138MB / 328MB","PIDs":"397"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"125.87%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"273MB / 41.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.60%","MemUsage":"47.27MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"1.63%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.58%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"568MB / 482MB","PIDs":"181"}
{"BlockIO":"297MB / 123kB","CPUPerc":"1.72%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.45%","MemUsage":"432.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"441kB / 106kB","PIDs":"67"}
{"BlockIO":"41MB / 54.2MB","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.96%","MemUsage":"76.26MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"842MB / 157MB","PIDs":"2"}
{"BlockIO":"406MB / 5.65GB","CPUPerc":"18.22%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"21.91%","MemUsage":"672.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"504MB / 848MB","PIDs":"92"}
{"BlockIO":"249MB / 511MB","CPUPerc":"33.65%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.28%","MemUsage":"498.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.56GB","PIDs":"84"}
{"BlockIO":"64.8MB / 11.4MB","CPUPerc":"0.11%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"703kB / 417kB","PIDs":"64"}
{"BlockIO":"169MB / 709MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"81.54MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.7MB / 46.3MB","PIDs":"11"}
```

### 2027-01-02T01:13:35.361281+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl -fsS localhost:8083/connectors/pms-connector/status
```

```text
{"name":"pms-connector","connector":{"state":"RUNNING","worker_id":"172.19.0.11:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"172.19.0.11:8083"}],"type":"source"}
exit_code=0
```

### 2027-01-02T01:13:35.469261+00:00

```sh
docker exec pms-engine-application-api-1 python -i
```

```text
Python 3.12.16 (main, Dec 19 2026, 03:10:33) [GCC 14.2.0] on linux
Type "help", "copyright", "credits" or "license" for more information.
>>> 

exit_code=0
```

### 2027-01-02T01:13:37.512318+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-kafka-connect-1
```

```text
pms-engine-application-flink-taskmanager-1 104.34% 2.228GiB / 3GiB 74.27%
pms-engine-application-kafka-connect-1 1.14% 447.3MiB / 7.75GiB 5.64%

exit_code=0
```

```text
2027-01-02T01:13:51.909039+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"3.74MB / 0B","CPUPerc":"0.06%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"6.90%","MemUsage":"52.96MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"200kB / 158kB","PIDs":"1"}
{"BlockIO":"43.3MB / 174MB","CPUPerc":"104.71%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.26%","MemUsage":"2.228GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"138MB / 328MB","PIDs":"397"}
{"BlockIO":"7.95MB / 815kB","CPUPerc":"127.09%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"14.76%","MemUsage":"37.78MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"273MB / 41.6MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.60%","MemUsage":"47.51MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"0.27%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"568MB / 482MB","PIDs":"181"}
{"BlockIO":"308MB / 360kB","CPUPerc":"1.39%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.65%","MemUsage":"448.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"462kB / 125kB","PIDs":"69"}
{"BlockIO":"43MB / 54.2MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.97%","MemUsage":"77.16MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"842MB / 157MB","PIDs":"2"}
{"BlockIO":"406MB / 5.65GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"20.95%","MemUsage":"643.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"504MB / 848MB","PIDs":"90"}
{"BlockIO":"249MB / 511MB","CPUPerc":"0.56%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.31%","MemUsage":"500.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.56GB","PIDs":"84"}
{"BlockIO":"64.8MB / 11.4MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"704kB / 418kB","PIDs":"64"}
{"BlockIO":"169MB / 709MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.04%","MemUsage":"82.57MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.7MB / 46.3MB","PIDs":"11"}
```

### 2027-01-02T01:13:59.487995+00:00

```sh
scripts/demo-compose up -d --no-deps payment-replay-mirror
```

```text
time="2027-01-02T02:13:59+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-payment-replay-mirror-1 Recreate 
 Container pms-engine-application-payment-replay-mirror-1 Recreated 
 Container pms-engine-application-payment-replay-mirror-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Started 

exit_code=0
```

### 2027-01-02T01:13:59.930332+00:00

```sh
docker exec -i pms-engine-application-api-1 python -
```

```text
OK: stale and unsafe recommendations are withheld; valid manual exceptions remain available

exit_code=0
```

### 2027-01-02T01:14:00.031032+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select slot_name,active,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn) from pg_replication_slots;'
```

```text
pms_platform_cdc|t|118142064

exit_code=0
```

### 2027-01-02T01:14:00.069567+00:00

```sh
docker logs --tail 4 pms-engine-application-payment-replay-mirror-1
```

```text

exit_code=0
```

```text
2027-01-02T01:14:13.976229+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"2.29MB / 4.91MB","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.41%","MemUsage":"32.68MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"7.61kB / 5.98kB","PIDs":"2"}
{"BlockIO":"3.76MB / 0B","CPUPerc":"0.56%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"6.92%","MemUsage":"53.16MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"574kB / 204kB","PIDs":"1"}
{"BlockIO":"44.8MB / 175MB","CPUPerc":"105.09%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"76.12%","MemUsage":"2.284GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"138MB / 329MB","PIDs":"499"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"0.26%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"569MB / 482MB","PIDs":"181"}
{"BlockIO":"308MB / 397kB","CPUPerc":"0.56%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.66%","MemUsage":"449.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"486kB / 148kB","PIDs":"69"}
{"BlockIO":"56.4MB / 54.2MB","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.02%","MemUsage":"81.02MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"842MB / 157MB","PIDs":"2"}
{"BlockIO":"406MB / 5.66GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"21.00%","MemUsage":"645.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"505MB / 848MB","PIDs":"90"}
{"BlockIO":"251MB / 511MB","CPUPerc":"0.78%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.14%","MemUsage":"566.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.56GB","PIDs":"109"}
{"BlockIO":"64.8MB / 11.4MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"704kB / 418kB","PIDs":"64"}
{"BlockIO":"170MB / 710MB","CPUPerc":"0.05%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"81.96MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.7MB / 46.4MB","PIDs":"10"}
```

2027-01-02T01:14:13.976229+00:00 WARNING: TaskManager memory >=75%

### 2027-01-02T01:14:19.107629+00:00

```sh
python3 tests/cdc_smoke.py
```

```text
OK: reservation insert and cancellation emitted in order with the booking.v1 fields

exit_code=0
```

```text
2027-01-02T01:14:36.041380+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"2.29MB / 4.91MB","CPUPerc":"0.09%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.41%","MemUsage":"32.68MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"14.4kB / 11.7kB","PIDs":"2"}
{"BlockIO":"3.76MB / 0B","CPUPerc":"0.06%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"7.02%","MemUsage":"53.9MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"581kB / 210kB","PIDs":"1"}
{"BlockIO":"44.8MB / 175MB","CPUPerc":"105.27%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"76.11%","MemUsage":"2.283GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"139MB / 329MB","PIDs":"499"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"0.24%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.57%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"569MB / 482MB","PIDs":"181"}
{"BlockIO":"308MB / 414kB","CPUPerc":"0.88%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.68%","MemUsage":"450.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"511kB / 170kB","PIDs":"67"}
{"BlockIO":"56.4MB / 54.2MB","CPUPerc":"44.58%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.10%","MemUsage":"87.28MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"844MB / 157MB","PIDs":"16"}
{"BlockIO":"407MB / 5.66GB","CPUPerc":"51.29%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"21.03%","MemUsage":"646.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"505MB / 850MB","PIDs":"95"}
{"BlockIO":"251MB / 512MB","CPUPerc":"0.93%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.10%","MemUsage":"484.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.57GB","PIDs":"84"}
{"BlockIO":"64.8MB / 11.4MB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"705kB / 418kB","PIDs":"64"}
{"BlockIO":"170MB / 710MB","CPUPerc":"10.08%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"82MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.8MB / 46.4MB","PIDs":"10"}
```

### 2027-01-02T01:14:36.232922+00:00

```sh
node --experimental-vm-modules tests/ui_acceptance.cjs
```

```text
(node:23372) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
/Users/morad/Projects/pms-engine-application/app/static/format.js:1
export const $=id=>document.getElementById('pms-'+id);
                            ^

TypeError: Cannot read properties of undefined (reading 'getElementById')
    at $ (/Users/morad/Projects/pms-engine-application/app/static/format.js:1:29)
    at showError (/Users/morad/Projects/pms-engine-application/app/static/app.js:8:27)
    at load (/Users/morad/Projects/pms-engine-application/app/static/app.js:49:1678)
    at process.processTicksAndRejections (node:internal/process/task_queues:104:5)

Node.js v25.8.0

exit_code=1
```

```text
2027-01-02T01:14:58.107766+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"2.29MB / 4.91MB","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.41%","MemUsage":"32.68MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"21.2kB / 17.5kB","PIDs":"2"}
{"BlockIO":"3.76MB / 0B","CPUPerc":"0.07%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"7.02%","MemUsage":"53.9MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"588kB / 217kB","PIDs":"1"}
{"BlockIO":"44.9MB / 175MB","CPUPerc":"110.22%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"76.13%","MemUsage":"2.284GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"139MB / 330MB","PIDs":"499"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"1.78%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.58%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"569MB / 482MB","PIDs":"182"}
{"BlockIO":"308MB / 451kB","CPUPerc":"0.46%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.68%","MemUsage":"450.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"532kB / 190kB","PIDs":"67"}
{"BlockIO":"56.4MB / 54.2MB","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.11%","MemUsage":"87.85MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"845MB / 157MB","PIDs":"2"}
{"BlockIO":"407MB / 5.66GB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"21.01%","MemUsage":"645.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"505MB / 851MB","PIDs":"93"}
{"BlockIO":"251MB / 512MB","CPUPerc":"77.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.06%","MemUsage":"560.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"421MB / 1.57GB","PIDs":"104"}
{"BlockIO":"64.8MB / 11.5MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"705kB / 418kB","PIDs":"64"}
{"BlockIO":"170MB / 710MB","CPUPerc":"1.70%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"81.98MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.8MB / 46.5MB","PIDs":"10"}
```

### 2027-01-02T01:15:04.852345+00:00

```sh
node --experimental-vm-modules tests/ui_acceptance.cjs
```

```text
(node:23408) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: live English UI, 10x7 grid, navigation and direct-route reloads

exit_code=0
```

### 2027-01-02T01:15:05.003768+00:00

```sh
python3 tests/pricing_today.py
```

```text
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/pricing_today.py", line 17, in <module>
    assert not missing, f'Portfolio {portfolio} has no current price for: {missing}'
           ^^^^^^^^^^^
AssertionError: Portfolio 1 has no current price for: ['APT-001', 'APT-002', 'APT-003', 'APT-004', 'APT-005', 'APT-006', 'APT-007', 'APT-008', 'APT-009', 'APT-010']

exit_code=1
```

```text
2027-01-02T01:15:20.183017+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"2.29MB / 4.91MB","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.41%","MemUsage":"32.68MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"27.9kB / 23.3kB","PIDs":"2"}
{"BlockIO":"3.76MB / 0B","CPUPerc":"0.10%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"7.02%","MemUsage":"53.9MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"596kB / 223kB","PIDs":"1"}
{"BlockIO":"45.1MB / 176MB","CPUPerc":"106.02%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"74.62%","MemUsage":"2.239GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"139MB / 330MB","PIDs":"495"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"154MB / 853MB","CPUPerc":"1.35%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.58%","MemUsage":"1.157GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"569MB / 482MB","PIDs":"182"}
{"BlockIO":"308MB / 467kB","CPUPerc":"0.64%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.68%","MemUsage":"450.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"554kB / 210kB","PIDs":"67"}
{"BlockIO":"56.4MB / 54.2MB","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.12%","MemUsage":"88.8MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"852MB / 158MB","PIDs":"2"}
{"BlockIO":"407MB / 5.66GB","CPUPerc":"32.90%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"21.15%","MemUsage":"649.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"505MB / 858MB","PIDs":"94"}
{"BlockIO":"251MB / 512MB","CPUPerc":"67.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.10%","MemUsage":"563.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"422MB / 1.57GB","PIDs":"103"}
{"BlockIO":"64.8MB / 11.5MB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"706kB / 419kB","PIDs":"64"}
{"BlockIO":"170MB / 710MB","CPUPerc":"1.77%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"82MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"47.9MB / 46.7MB","PIDs":"10"}
```

### 2027-01-02T01:15:30.459072+00:00

```sh
docker stop --timeout 5 pms-engine-application-payment-replay-mirror-1
```

```text
pms-engine-application-payment-replay-mirror-1

exit_code=0
```

### 2027-01-02T01:15:32.032110+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-price 914bfe2d5e17ddafc6233a2009edf3a9 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "914bfe2d5e17ddafc6233a2009edf3a9" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job 914bfe2d5e17ddafc6233a2009edf3a9.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-price/savepoint-914bfe-3ddd6981baa0

exit_code=0
```

### 2027-01-02T01:15:33.011172+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-market dae20c2bb557b6971b9d153b321e344a -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "dae20c2bb557b6971b9d153b321e344a" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job dae20c2bb557b6971b9d153b321e344a.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-market/savepoint-dae20c-333bfa35964e

exit_code=0
```

```text
2027-01-02T01:15:41.955316+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"3.76MB / 0B","CPUPerc":"0.22%","Container":"0e521f5d79447250f1d2559416aff5655c9a341ceb05702c39a2c9c903e63ad7","ID":"0e521f5d7944","MemPerc":"7.02%","MemUsage":"53.9MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"603kB / 229kB","PIDs":"1"}
{"BlockIO":"53MB / 178MB","CPUPerc":"0.87%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"49.69%","MemUsage":"1.491GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"139MB / 330MB","PIDs":"82"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.04%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"166MB / 854MB","CPUPerc":"1.03%","Container":"15f2a41302437ecf9d8241fee32df910cc64c54c9b80c00aba6e58622326a796","ID":"15f2a4130243","MemPerc":"38.75%","MemUsage":"1.162GiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"570MB / 482MB","PIDs":"148"}
{"BlockIO":"308MB / 500kB","CPUPerc":"1.35%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.70%","MemUsage":"452.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"577kB / 231kB","PIDs":"66"}
{"BlockIO":"56.4MB / 54.2MB","CPUPerc":"0.28%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"1.12%","MemUsage":"88.79MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"852MB / 158MB","PIDs":"2"}
{"BlockIO":"407MB / 5.66GB","CPUPerc":"0.46%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"22.07%","MemUsage":"678.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"505MB / 858MB","PIDs":"96"}
{"BlockIO":"251MB / 512MB","CPUPerc":"1.32%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.10%","MemUsage":"484.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"422MB / 1.57GB","PIDs":"84"}
{"BlockIO":"64.8MB / 11.5MB","CPUPerc":"0.17%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.50%","MemUsage":"118.7MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"707kB / 419kB","PIDs":"64"}
{"BlockIO":"170MB / 710MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"1.03%","MemUsage":"82MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"48MB / 46.7MB","PIDs":"10"}
```

Planned maintenance: resource monitor paused while TaskManager is intentionally stopped; producers are already stopped. It will be rearmed before load. Both fresh savepoints are recorded above.

### 2027-01-02T01:15:49.818333+00:00

```sh
docker stop --timeout 5 pms-engine-application-lakehouse-consumer-1 pms-engine-application-price-history-projector-1 pms-engine-application-api-1 pms-engine-application-kafka-connect-1 pms-engine-application-flink-taskmanager-1 pms-engine-application-flink-jobmanager-1 pms-engine-application-localstack-1 pms-engine-application-kafka-1 pms-engine-application-zookeeper-1 pms-engine-application-postgres-1
```

```text
pms-engine-application-lakehouse-consumer-1
pms-engine-application-price-history-projector-1
pms-engine-application-api-1
pms-engine-application-kafka-connect-1
pms-engine-application-flink-taskmanager-1
pms-engine-application-flink-jobmanager-1
pms-engine-application-localstack-1
pms-engine-application-kafka-1
pms-engine-application-zookeeper-1
pms-engine-application-postgres-1

exit_code=0
```

### 2027-01-02T01:15:49.870766+00:00

```sh
docker ps --filter label=com.docker.compose.project=pms-engine-application --format '{{.Names}} {{.Status}}'
```

```text

exit_code=0
```

### 2027-01-02T01:15:55.334666+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 160 postgres zookeeper kafka localstack
```

```text
time="2027-01-02T02:15:50+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-zookeeper-1 Starting 
 Container pms-engine-application-postgres-1 Starting 
 Container pms-engine-application-localstack-1 Starting 
 Container pms-engine-application-localstack-1 Started 
 Container pms-engine-application-postgres-1 Started 
 Container pms-engine-application-zookeeper-1 Started 
 Container pms-engine-application-kafka-1 Starting 
 Container pms-engine-application-kafka-1 Started 
 Container pms-engine-application-zookeeper-1 Waiting 
 Container pms-engine-application-kafka-1 Waiting 
 Container pms-engine-application-postgres-1 Waiting 
 Container pms-engine-application-localstack-1 Waiting 
 Container pms-engine-application-zookeeper-1 Healthy 
 Container pms-engine-application-postgres-1 Healthy 
container pms-engine-application-kafka-1 exited (1)

exit_code=1
```

### 2027-01-02T01:16:08.392076+00:00

```sh
docker logs --tail 35 pms-engine-application-kafka-1
```

```text
[2027-01-02 01:15:54,467] INFO [feature-zk-node-event-process-thread]: Shutdown completed (kafka.server.FinalizedFeatureChangeListener$ChangeNotificationProcessorThread)
[2027-01-02 01:15:54,468] INFO [ZooKeeperClient Kafka server] Closing. (kafka.zookeeper.ZooKeeperClient)
[2027-01-02 01:15:54,575] INFO Session: 0x1000187b95b0001 closed (org.apache.zookeeper.ZooKeeper)
[2027-01-02 01:15:54,575] INFO EventThread shut down for session: 0x1000187b95b0001 (org.apache.zookeeper.ClientCnxn)
[2027-01-02 01:15:54,576] INFO [ZooKeeperClient Kafka server] Closed. (kafka.zookeeper.ZooKeeperClient)
[2027-01-02 01:15:54,576] INFO [ThrottledChannelReaper-Fetch]: Shutting down (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,576] INFO [ThrottledChannelReaper-Fetch]: Stopped (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,576] INFO [ThrottledChannelReaper-Fetch]: Shutdown completed (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,576] INFO [ThrottledChannelReaper-Produce]: Shutting down (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-Produce]: Stopped (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-Produce]: Shutdown completed (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-Request]: Shutting down (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-Request]: Stopped (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-Request]: Shutdown completed (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-ControllerMutation]: Shutting down (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-ControllerMutation]: Stopped (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,577] INFO [ThrottledChannelReaper-ControllerMutation]: Shutdown completed (kafka.server.ClientQuotaManager$ThrottledChannelReaper)
[2027-01-02 01:15:54,578] INFO [SocketServer listenerType=ZK_BROKER, nodeId=1] Shutting down socket server (kafka.network.SocketServer)
[2027-01-02 01:15:54,583] INFO [SocketServer listenerType=ZK_BROKER, nodeId=1] Shutdown completed (kafka.network.SocketServer)
[2027-01-02 01:15:54,584] INFO Metrics scheduler closed (org.apache.kafka.common.metrics.Metrics)
[2027-01-02 01:15:54,584] INFO Metrics reporters closed (org.apache.kafka.common.metrics.Metrics)
[2027-01-02 01:15:54,584] INFO Broker and topic stats closed (kafka.server.BrokerTopicStats)
[2027-01-02 01:15:54,586] INFO App info kafka.server for 1 unregistered (org.apache.kafka.common.utils.AppInfoParser)
[2027-01-02 01:15:54,586] INFO [KafkaServer id=1] shut down completed (kafka.server.KafkaServer)
[2027-01-02 01:15:54,586] ERROR Exiting Kafka due to fatal exception during startup. (kafka.Kafka$)
org.apache.zookeeper.KeeperException$NodeExistsException: KeeperErrorCode = NodeExists
	at org.apache.zookeeper.KeeperException.create(KeeperException.java:126)
	at kafka.zk.KafkaZkClient$CheckedEphemeral.getAfterNodeExists(KafkaZkClient.scala:2189)
	at kafka.zk.KafkaZkClient$CheckedEphemeral.create(KafkaZkClient.scala:2127)
	at kafka.zk.KafkaZkClient.checkedEphemeralCreate(KafkaZkClient.scala:2094)
	at kafka.zk.KafkaZkClient.registerBroker(KafkaZkClient.scala:106)
	at kafka.server.KafkaServer.startup(KafkaServer.scala:368)
	at kafka.Kafka$.main(Kafka.scala:113)
	at kafka.Kafka.main(Kafka.scala)
[2027-01-02 01:15:54,586] INFO [KafkaServer id=1] shutting down (kafka.server.KafkaServer)

exit_code=0
```

### 2027-01-02T01:16:08.436384+00:00

```sh
docker logs --tail 10 pms-engine-application-zookeeper-1
```

```text
[2027-01-02 01:15:52,087] INFO The digest in the snapshot has digest version of 2, with zxid as 0x298, and digest value as 594438042990 (org.apache.zookeeper.server.DataTree)
[2027-01-02 01:15:52,094] INFO 36 txns loaded in 4 ms (org.apache.zookeeper.server.persistence.FileTxnSnapLog)
[2027-01-02 01:15:52,094] INFO Snapshot loaded in 14 ms, highest zxid is 0x2bc, digest is 597496305062 (org.apache.zookeeper.server.ZKDatabase)
[2027-01-02 01:15:52,094] INFO Snapshotting: 0x2bc to /var/lib/zookeeper/data/version-2/snapshot.2bc (org.apache.zookeeper.server.persistence.FileTxnSnapLog)
[2027-01-02 01:15:52,096] INFO Snapshot taken in 2 ms (org.apache.zookeeper.server.ZooKeeperServer)
[2027-01-02 01:15:52,100] INFO PrepRequestProcessor (sid:0) started, reconfigEnabled=false (org.apache.zookeeper.server.PrepRequestProcessor)
[2027-01-02 01:15:52,100] INFO zookeeper.request_throttler.shutdownTimeout = 10000 ms (org.apache.zookeeper.server.RequestThrottler)
[2027-01-02 01:15:52,104] INFO Using checkIntervalMs=60000 maxPerMinute=10000 maxNeverUsedIntervalMs=0 (org.apache.zookeeper.server.ContainerManager)
[2027-01-02 01:15:52,105] INFO ZooKeeper audit is disabled. (org.apache.zookeeper.audit.ZKAuditProvider)
[2027-01-02 01:15:53,122] INFO Creating new log file: log.2bd (org.apache.zookeeper.server.persistence.FileTxnLog)

exit_code=0
```

### 2027-01-02T01:16:08.476276+00:00

```sh
docker inspect pms-engine-application-localstack-1 --format '{{json .State.Health}}'
```

```text
{"Status":"healthy","FailingStreak":0,"Log":[{"Start":"2027-01-02T01:15:06.724085085Z","End":"2027-01-02T01:15:09.112183545Z","ExitCode":0,"Output":""},{"Start":"2027-01-02T01:15:19.114940049Z","End":"2027-01-02T01:15:19.493229049Z","ExitCode":0,"Output":""},{"Start":"2027-01-02T01:15:29.494636763Z","End":"2027-01-02T01:15:29.874708054Z","ExitCode":0,"Output":""},{"Start":"2027-01-02T01:15:39.875954503Z","End":"2027-01-02T01:15:44.320525047Z","ExitCode":0,"Output":""},{"Start":"2027-01-02T01:15:55.196450761Z","End":"2027-01-02T01:16:00.467489471Z","ExitCode":0,"Output":""}]}

exit_code=0
```

### 2027-01-02T01:16:25.102495+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 160 kafka
```

```text
time="2027-01-02T02:16:18+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-1 Starting 
 Container pms-engine-application-kafka-1 Started 
 Container pms-engine-application-kafka-1 Waiting 
 Container pms-engine-application-kafka-1 Healthy 

exit_code=0
```

### 2027-01-02T01:16:35.993539+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 120 api flink-jobmanager
```

```text
time="2027-01-02T02:16:25+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-jobmanager-1 Recreate 
 Container pms-engine-application-flink-jobmanager-1 Recreated 
 Container pms-engine-application-flink-jobmanager-1 Starting 
 Container pms-engine-application-api-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Started 
 Container pms-engine-application-api-1 Started 
 Container pms-engine-application-api-1 Waiting 
 Container pms-engine-application-flink-jobmanager-1 Waiting 
 Container pms-engine-application-api-1 Healthy 
 Container pms-engine-application-flink-jobmanager-1 Healthy 

exit_code=0
```

### 2027-01-02T01:16:36.294367+00:00

```sh
scripts/demo-compose up -d --no-deps flink-taskmanager kafka-connect
```

```text
time="2027-01-02T02:16:36+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-connect-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-kafka-connect-1 Started 
 Container pms-engine-application-flink-taskmanager-1 Started 

exit_code=0
```

### 2027-01-02T01:16:46.316272+00:00

```sh
scripts/demo-compose run --rm --no-deps -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-price/savepoint-914bfe-3ddd6981baa0 -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-market/savepoint-dae20c-333bfa35964e flink-submit
```

```text
time="2027-01-02T02:16:36+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-submit-run-d06028334b62 Creating 
 Container pms-engine-application-flink-submit-run-d06028334b62 Created 
Restoring pms-price-engine from file:/checkpoints/acceptance-20270102-price/savepoint-914bfe-3ddd6981baa0
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Using Any for unsupported type: typing.Sequence[~T]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "flink_job_starting", "timestamp": "2027-01-02T01:16:41.353925Z", "level": "info"}
Job has been submitted with JobID fdeca0d0df7cb57de517b9a391266991
Restoring market-pulse-job from file:/checkpoints/acceptance-20270102-market/savepoint-dae20c-333bfa35964e
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Using Any for unsupported type: typing.Sequence[~T]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "market_pulse_job_starting", "timestamp": "2027-01-02T01:16:45.302064Z", "level": "info"}
Job has been submitted with JobID 6bb691c1b4c12a96e40a0c5915b09f26

exit_code=0
```

```text
2027-01-02T01:16:51.976284+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"31.7MB / 196MB","CPUPerc":"2.20%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"26.96%","MemUsage":"828.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.6MB / 86.7MB","PIDs":"155"}
{"BlockIO":"12.9MB / 127MB","CPUPerc":"7.34%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"56.58%","MemUsage":"1.697GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"86.7MB / 696kB","PIDs":"326"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 201kB","CPUPerc":"2.20%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"4.94%","MemUsage":"391.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"446kB / 108kB","PIDs":"67"}
{"BlockIO":"1.77MB / 0B","CPUPerc":"0.22%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.56%","MemUsage":"44.62MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"12.8kB / 9.28kB","PIDs":"2"}
{"BlockIO":"251MB / 2.61MB","CPUPerc":"0.40%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"8.91%","MemUsage":"273.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"32.3kB / 6.76kB","PIDs":"61"}
{"BlockIO":"9.51MB / 819kB","CPUPerc":"10.79%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"4.87%","MemUsage":"386.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"131kB / 322kB","PIDs":"83"}
{"BlockIO":"25.8MB / 352kB","CPUPerc":"0.11%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.08%","MemUsage":"85.87MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"41kB / 54.1kB","PIDs":"64"}
{"BlockIO":"24MB / 2.72MB","CPUPerc":"2.63%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.41%","MemUsage":"32.31MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"90.2kB / 230kB","PIDs":"9"}
```

### 2027-01-02T01:17:09.331097+00:00

```sh
scripts/demo-compose up -d --no-deps payment-replay-mirror price-history-projector
```

```text
time="2027-01-02T02:17:09+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-price-history-projector-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Starting 
 Container pms-engine-application-price-history-projector-1 Started 
 Container pms-engine-application-payment-replay-mirror-1 Started 

exit_code=0
```

### 2027-01-02T01:17:11.590625+00:00

```sh
python3 scripts/start_aws_history.py --profile personal --bucket pms-demo-history-20261228105830889900000001 --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build --consumer-name pms-price-history-bronze-v1 --batch-size 1500
```

```text
time="2027-01-02T02:17:09+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-run-a5a35365f083 Creating 
 Container pms-engine-application-lakehouse-consumer-run-a5a35365f083 Created 
2027-01-02 01:17:10,253 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:17:10,254 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.5', 29092)]>: Broker version identified as 2.6
2027-01-02 01:17:10,254 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:17:10,256 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:17:10,256 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:17:10,256 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 01:17:10,364 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=238505
Starting history consumer with temporary credentials expiring at 2027-01-02T02:17:11+00:00
time="2027-01-02T02:17:11+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-1 Recreate 
 Container pms-engine-application-lakehouse-consumer-1 Recreated 
 Container pms-engine-application-lakehouse-consumer-1 Starting 
 Container pms-engine-application-lakehouse-consumer-1 Started 

exit_code=0
```

### 2027-01-02T01:17:11.740017+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl -fsS localhost:8083/connectors/pms-connector/status
```

```text
{"name":"pms-connector","connector":{"state":"RUNNING","worker_id":"172.19.0.8:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"172.19.0.8:8083"}],"type":"source"}
exit_code=0
```

### 2027-01-02T01:17:11.818962+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"6bb691c1b4c12a96e40a0c5915b09f26","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798852605794,"end-time":-1,"duration":26017,"state":"RUNNING","last-modification":1798852608027,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"fdeca0d0df7cb57de517b9a391266991","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798852601900,"end-time":-1,"duration":29911,"state":"RUNNING","last-modification":1798852605192,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

### 2027-01-02T01:17:12.279333+00:00

```sh
scripts/demo-compose up -d --no-deps market-kafka-simulator simulator
```

```text
time="2027-01-02T02:17:11+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-simulator-1 Recreate 
 Container pms-engine-application-market-kafka-simulator-1 Recreate 
 Container pms-engine-application-simulator-1 Recreated 
 Container pms-engine-application-market-kafka-simulator-1 Recreated 
 Container pms-engine-application-market-kafka-simulator-1 Starting 
 Container pms-engine-application-simulator-1 Starting 
 Container pms-engine-application-market-kafka-simulator-1 Started 
 Container pms-engine-application-simulator-1 Started 

exit_code=0
```

```text
2027-01-02T01:17:14.069410+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.06MB / 5.94MB","CPUPerc":"0.10%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"7.64%","MemUsage":"58.71MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"8.63kB / 3.72kB","PIDs":"1"}
{"BlockIO":"31.7MB / 196MB","CPUPerc":"7.53%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.00%","MemUsage":"829.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.7MB / 86.7MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.14%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.41MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"5.44kB / 3.49kB","PIDs":"2"}
{"BlockIO":"13MB / 127MB","CPUPerc":"50.07%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"63.08%","MemUsage":"1.892GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"86.9MB / 874kB","PIDs":"370"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.77%","MemUsage":"35.25MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"355kB / 15.5kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 291kB","CPUPerc":"2.21%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"4.98%","MemUsage":"395.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"469kB / 129kB","PIDs":"69"}
{"BlockIO":"1.77MB / 0B","CPUPerc":"0.15%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.56%","MemUsage":"44.62MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"19.2kB / 13.7kB","PIDs":"2"}
{"BlockIO":"251MB / 2.67MB","CPUPerc":"0.33%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"8.92%","MemUsage":"273.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"33.3kB / 7.29kB","PIDs":"61"}
{"BlockIO":"9.54MB / 1.09MB","CPUPerc":"9.21%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"4.97%","MemUsage":"394.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"285kB / 886kB","PIDs":"83"}
{"BlockIO":"25.8MB / 385kB","CPUPerc":"0.08%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.08%","MemUsage":"85.87MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"42.5kB / 54.4kB","PIDs":"64"}
{"BlockIO":"25.1MB / 2.72MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.46%","MemUsage":"36.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"111kB / 244kB","PIDs":"11"}
{"BlockIO":"22.5MB / 0B","CPUPerc":"1.22%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.64MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"8.98kB / 39.4kB","PIDs":"2"}
{"BlockIO":"16.9MB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.38MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"2.38kB / 1.41kB","PIDs":"1"}
```

### 2027-01-02T01:17:20.930259+00:00

```sh
python3 tests/pricing_today.py
```

```text
OK: today (2027-01-02) has current prices for all 30 demo apartments

exit_code=0
```

### 2027-01-02T01:17:21.188204+00:00

```sh
python3 tests/pricing_integration.py
```

```text
Traceback (most recent call last):
  File "/Users/morad/Projects/pms-engine-application/tests/pricing_integration.py", line 15, in <module>
    assert calendar['prices'], 'No matching current prices found for the next seven nights'
           ~~~~~~~~^^^^^^^^^^
AssertionError: No matching current prices found for the next seven nights

exit_code=1
```

### 2027-01-02T01:17:24.355097+00:00

```sh
node --experimental-vm-modules tests/ui_acceptance.cjs
```

```text
(node:23649) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: live English UI, 10x7 grid, navigation and direct-route reloads

exit_code=0
```

### 2027-01-02T01:17:24.446752+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select count(*) from pms.reservation; select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
600
pms-price-history-bronze-v1|238625

exit_code=0
```

### 2027-01-02T01:17:25.492901+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 23.23% 1.985GiB / 3GiB 66.18%
pms-engine-application-lakehouse-consumer-1 5.38% 60.34MiB / 768MiB 7.86%

exit_code=0
```

```text
2027-01-02T01:17:36.188489+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.29%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.62MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"9.78kB / 48.4kB","PIDs":"2"}
{"BlockIO":"16.9MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.37MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"2.89kB / 1.5kB","PIDs":"1"}
{"BlockIO":"1.06MB / 5.94MB","CPUPerc":"0.14%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"7.86%","MemUsage":"60.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"1.55MB / 129kB","PIDs":"1"}
{"BlockIO":"31.7MB / 196MB","CPUPerc":"4.86%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.01%","MemUsage":"829.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.8MB / 86.8MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.15%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.41MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"12.2kB / 8.99kB","PIDs":"2"}
{"BlockIO":"16.1MB / 127MB","CPUPerc":"8.71%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"66.27%","MemUsage":"1.988GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.2MB / 4.85MB","PIDs":"394"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.28%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.81%","MemUsage":"35.34MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"1.99MB / 268kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.03%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 307kB","CPUPerc":"1.71%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"4.99%","MemUsage":"395.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"538kB / 180kB","PIDs":"69"}
{"BlockIO":"4.97MB / 0B","CPUPerc":"0.28%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.06MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"7.44MB / 1.15MB","PIDs":"2"}
{"BlockIO":"252MB / 30MB","CPUPerc":"0.45%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.65%","MemUsage":"327.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"2.86MB / 7.37MB","PIDs":"70"}
{"BlockIO":"9.56MB / 1.25MB","CPUPerc":"15.45%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.11%","MemUsage":"405.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"2.09MB / 4.14MB","PIDs":"83"}
{"BlockIO":"25.8MB / 397kB","CPUPerc":"0.13%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.08%","MemUsage":"85.87MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"43.4kB / 54.8kB","PIDs":"64"}
{"BlockIO":"28.4MB / 6.29MB","CPUPerc":"0.06%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.50%","MemUsage":"39.31MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"414kB / 608kB","PIDs":"11"}
```

### 2027-01-02T01:17:46.122539+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -c '\d pms.payment_lines' -c 'select apartment_id,version,target_margin,competitiveness_discount from pms.pricing_strategies where apartment_id='"'"'APT-001'"'"' order by version desc limit 1; select event_id,apartment_id,billing_period_start,payment_status from pms.payment_lines where apartment_id='"'"'APT-001'"'"' order by billing_period_start desc limit 2;'
```

```text
                                                               Table "pms.payment_lines"
        Column        |           Type           | Collation | Nullable |                                    Default                                    
----------------------+--------------------------+-----------+----------+-------------------------------------------------------------------------------
 event_id             | uuid                     |           | not null | gen_random_uuid()
 schema_version       | text                     |           | not null | '2.0'::text
 apartment_id         | text                     |           | not null | 
 apartment_reference  | text                     |           | not null | 
 cost_definition_id   | uuid                     |           | not null | 
 description          | text                     |           | not null | 
 supplier_name        | text                     |           |          | 
 supplier_tax_id      | text                     |           |          | 
 invoice_number       | text                     |           |          | 
 billing_period_start | date                     |           | not null | 
 billing_period_end   | date                     |           | not null | 
 amount_gross         | numeric(10,2)            |           | not null | 
 vat_rate             | numeric(4,3)             |           | not null | 
 amount_net           | numeric(10,2)            |           |          | generated always as (round(amount_gross / (1::numeric + vat_rate), 2)) stored
 currency             | text                     |           | not null | 'EUR'::text
 due_date             | date                     |           |          | 
 payment_date         | date                     |           |          | 
 payment_method       | text                     |           |          | 
 payment_status       | text                     |           | not null | 
 source               | text                     |           | not null | 
 created_at           | timestamp with time zone |           | not null | now()
 updated_at           | timestamp with time zone |           |          | 
Indexes:
    "payment_lines_pkey" PRIMARY KEY, btree (event_id)
Check constraints:
    "payment_lines_amount_gross_check" CHECK (amount_gross >= 0::numeric)
    "payment_lines_check" CHECK (billing_period_end >= billing_period_start)
    "payment_lines_currency_check" CHECK (currency = 'EUR'::text)
    "payment_lines_payment_method_check" CHECK (payment_method IS NULL OR (payment_method = ANY (ARRAY['bank_transfer'::text, 'direct_debit'::text, 'card'::text, 'cash'::text])))
    "payment_lines_payment_status_check" CHECK (payment_status = ANY (ARRAY['pending'::text, 'paid'::text, 'overdue'::text, 'disputed'::text]))
    "payment_lines_schema_version_check" CHECK (schema_version = '2.0'::text)
    "payment_lines_source_check" CHECK (source = ANY (ARRAY['bank_statement'::text, 'manual_entry'::text, 'synthetic'::text]))
    "payment_lines_vat_rate_check" CHECK (vat_rate = ANY (ARRAY[0.0, 0.04, 0.10, 0.21]))
Publications:
    "pms_platform_publication"

 apartment_id | version | target_margin | competitiveness_discount 
--------------+---------+---------------+--------------------------
 APT-001      |       5 |        0.2500 |                   0.0400
(1 row)

               event_id               | apartment_id | billing_period_start | payment_status 
--------------------------------------+--------------+----------------------+----------------
 815d0078-1c1c-4b5d-b571-a287840c7e32 | APT-001      | 2026-12-01           | paid
(1 row)


exit_code=0
```

### 2027-01-02T01:17:46.161050+00:00

```sh
docker logs --tail 8 pms-engine-application-simulator-1
```

```text
2027-01-02 01:17:42,562 INFO No free interval found in this cycle

exit_code=0
```

### 2027-01-02T01:17:46.385853+00:00

```sh
python3 tests/pricing_integration.py
```

```text
OK: API returned 32 price decisions and market windows for the selected portfolio

exit_code=0
```

### 2027-01-02T01:17:46.540919+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
market-pulse-job {"completed": {"className": "completed", "id": 396, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798852608028, "latest_ack_timestamp": 1798852608068, "checkpointed_size": 143730, "state_size": 143730, "end_to_end_duration": 40, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/6bb691c1b4c12a96e40a0c5915b09f26/chk-396", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 395, "restore_timestamp": 1798852605817, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-market/savepoint-dae20c-333bfa35964e"}}
Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows, Map -> Sink: Unnamed {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
pms-price-engine {"completed": {"className": "completed", "id": 379, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798852665194, "latest_ack_timestamp": 1798852665960, "checkpointed_size": 213865, "state_size": 689145, "end_to_end_duration": 766, "alignment_buffered": 0, "processed_data": 330831, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/fdeca0d0df7cb57de517b9a391266991/chk-379", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 377, "restore_timestamp": 1798852602123, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-price/savepoint-914bfe-3ddd6981baa0"}}
Source: market-price-bridge -> Map, _stream_key_by_map_operator {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
taskmanagers {"taskmanagers": [{"id": "172.19.0.9:41481-2bf982", "path": "pekko.tcp://flink@172.19.0.9:41481/user/rpc/taskmanager_0", "dataPort": 35587, "jmxPort": -1, "timeSinceLastHeartbeat": 1798852657647, "slotsNumber": 2, "freeSlots": 0, "assignedTasks": 24, "totalResource": {"cpuCores": 2.0, "taskHeapMemory": 384, "taskOffHeapMemory": 0, "managedMemory": 512, "networkMemory": 96, "extendedResources": {}}, "freeResource": {"cpuCores": 0.0, "taskHeapMemory": 0, "taskOffHeapMemory": 0, "managedMemory": 0, "networkMemory": 0, "extendedResources": {}}, "hardware": {"cpuCores": 10, "physicalMemory": 3221225472, "freeMemory": 536870912, "managedMemory": 536870912}, "memoryConfiguration": {"frameworkHeap": 134217728, "taskHeap": 402653184, "frameworkOffHeap": 134217728, "taskOffHeap": 0, "networkMemory": 100663296, "managedMemory": 536870912, "jvmMetaspace": 268435456, "jvmOverhead": 234881024, "totalFlinkMemory": 1308622848, "totalProcessMemory": 1811939328}}]}

exit_code=0
```

```text
2027-01-02T01:17:58.279645+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.15%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.68MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"10.9kB / 95.5kB","PIDs":"2"}
{"BlockIO":"16.9MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.4MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"16.7kB / 13.4kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"3.99%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"7.87%","MemUsage":"60.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2.86MB / 263kB","PIDs":"1"}
{"BlockIO":"31.9MB / 196MB","CPUPerc":"1.41%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.85%","MemUsage":"855.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.6MB / 86.8MB","PIDs":"164"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.10%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"19.2kB / 15kB","PIDs":"2"}
{"BlockIO":"16.1MB / 128MB","CPUPerc":"17.40%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"68.42%","MemUsage":"2.053GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.7MB / 9MB","PIDs":"398"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"6.78%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.83%","MemUsage":"35.41MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"3.4MB / 521kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.02%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 340kB","CPUPerc":"0.91%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"4.99%","MemUsage":"396.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"608kB / 231kB","PIDs":"68"}
{"BlockIO":"4.97MB / 0B","CPUPerc":"3.96%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.34MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"7.98MB / 1.37MB","PIDs":"2"}
{"BlockIO":"252MB / 55.7MB","CPUPerc":"27.00%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.68%","MemUsage":"328.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"4.85MB / 8.06MB","PIDs":"70"}
{"BlockIO":"9.56MB / 1.45MB","CPUPerc":"31.14%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.64%","MemUsage":"447.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"3.71MB / 7.02MB","PIDs":"99"}
{"BlockIO":"25.8MB / 422kB","CPUPerc":"0.08%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.08%","MemUsage":"85.88MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"43.8kB / 55kB","PIDs":"64"}
{"BlockIO":"31MB / 9.72MB","CPUPerc":"1.70%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.52%","MemUsage":"41.39MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"593kB / 769kB","PIDs":"11"}
```

```text
2027-01-02T01:18:20.376232+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.13%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.68MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"11.6kB / 109kB","PIDs":"2"}
{"BlockIO":"16.9MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.4MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"30.5kB / 25.3kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"4.68%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"7.94%","MemUsage":"60.97MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"3.85MB / 394kB","PIDs":"1"}
{"BlockIO":"31.9MB / 196MB","CPUPerc":"0.87%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.86%","MemUsage":"855.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.7MB / 86.8MB","PIDs":"164"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"26.1kB / 20.8kB","PIDs":"2"}
{"BlockIO":"16.1MB / 128MB","CPUPerc":"35.46%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"68.61%","MemUsage":"2.058GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.1MB / 11.6MB","PIDs":"413"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"8.52%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.83%","MemUsage":"35.41MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"4.45MB / 711kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 389kB","CPUPerc":"0.89%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.00%","MemUsage":"396.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"668kB / 278kB","PIDs":"67"}
{"BlockIO":"4.97MB / 0B","CPUPerc":"2.98%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.34MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"8.17MB / 1.52MB","PIDs":"2"}
{"BlockIO":"253MB / 74.8MB","CPUPerc":"48.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.71%","MemUsage":"328.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"6.35MB / 8.37MB","PIDs":"71"}
{"BlockIO":"9.56MB / 1.61MB","CPUPerc":"22.66%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.18%","MemUsage":"411.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"4.96MB / 9.24MB","PIDs":"83"}
{"BlockIO":"25.8MB / 442kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.10%","MemUsage":"87.59MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"44.5kB / 55.4kB","PIDs":"64"}
{"BlockIO":"32MB / 11.4MB","CPUPerc":"0.13%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.54%","MemUsage":"42.58MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"700kB / 867kB","PIDs":"11"}
```

```text
2027-01-02T01:18:41.991935+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.33%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.73MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"12.9kB / 156kB","PIDs":"2"}
{"BlockIO":"16.9MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.4MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"30.8kB / 25.3kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"1.94%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.18%","MemUsage":"62.84MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"5.59MB / 580kB","PIDs":"1"}
{"BlockIO":"31.9MB / 196MB","CPUPerc":"1.05%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.85%","MemUsage":"855.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.8MB / 86.9MB","PIDs":"162"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.29%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.5MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"34.6kB / 28.3kB","PIDs":"2"}
{"BlockIO":"16.2MB / 128MB","CPUPerc":"11.18%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"69.77%","MemUsage":"2.093GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.6MB / 16MB","PIDs":"462"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.83%","MemUsage":"35.41MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"6.32MB / 1.03MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 434kB","CPUPerc":"1.29%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.13%","MemUsage":"406.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"753kB / 338kB","PIDs":"66"}
{"BlockIO":"4.97MB / 0B","CPUPerc":"3.36%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.36MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"9.68MB / 2.74MB","PIDs":"2"}
{"BlockIO":"253MB / 108MB","CPUPerc":"4.42%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.66%","MemUsage":"358.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"9.22MB / 10MB","PIDs":"73"}
{"BlockIO":"9.58MB / 1.82MB","CPUPerc":"2.06%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.34%","MemUsage":"424.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"7.09MB / 13.1MB","PIDs":"83"}
{"BlockIO":"25.8MB / 463kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.10%","MemUsage":"87.59MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"45.3kB / 55.7kB","PIDs":"64"}
{"BlockIO":"33.6MB / 15.5MB","CPUPerc":"3.20%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.56%","MemUsage":"44.12MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"986kB / 1.16MB","PIDs":"11"}
```

### 2027-01-02T01:18:48.098842+00:00

```sh
python3 tests/live_rule_acceptance.py
```

```text
COMMAND: UPDATE pms.payment_lines SET updated_at=now() WHERE apartment_id=APT-001
UPDATE 1
COMMAND: UPDATE pms.payment_lines SET updated_at=now() WHERE apartment_id=APT-001
UPDATE 1
{"new_version": 6, "restored_parameters_version": 7, "restored_price_visible": true, "stale_version_withheld": true, "strategy_recalculated_after_explicit_cost_refresh": true, "strategy_recalculated_without_cost_event": false}
ACCEPTANCE GAP: strategy alone plus a market event did not recalculate; explicit cost refresh was required

exit_code=1
```

### 2027-01-02T01:18:53.524904+00:00

```sh
docker logs --tail 8 pms-engine-application-simulator-1
```

```text
2027-01-02 01:17:42,562 INFO No free interval found in this cycle
2027-01-02 01:18:12,599 INFO No free interval found in this cycle
2027-01-02 01:18:42,616 INFO Created simulated reservation for APT-011 starting 2027-01-10

exit_code=0
```

### 2027-01-02T01:18:54.568706+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1
```

```text
pms-engine-application-flink-taskmanager-1 2.113GiB / 3GiB 70.44% 12.08%

exit_code=0
```

### 2027-01-02T01:18:55.488062+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-payment-replay-mirror-v4
```

```text

Consumer group 'pms-payment-replay-mirror-v4' has no active members.

GROUP                        TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
pms-payment-replay-mirror-v4 payment-events.v1 0          182             182             0               -               -               -

exit_code=0
```

```text
2027-01-02T01:19:04.088641+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.24%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.73MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"13.6kB / 165kB","PIDs":"2"}
{"BlockIO":"16.9MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.4MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"37.2kB / 30.5kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"0.11%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"8.6MB / 844kB","PIDs":"1"}
{"BlockIO":"31.9MB / 197MB","CPUPerc":"1.27%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.89%","MemUsage":"856.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.2MB / 86.9MB","PIDs":"161"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.33%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.51MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"42.8kB / 35.4kB","PIDs":"2"}
{"BlockIO":"16.2MB / 128MB","CPUPerc":"15.87%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"70.91%","MemUsage":"2.127GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"89.4MB / 24MB","PIDs":"524"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.17%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"9.54MB / 1.55MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 471kB","CPUPerc":"1.10%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.13%","MemUsage":"407.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"879kB / 425kB","PIDs":"66"}
{"BlockIO":"4.97MB / 0B","CPUPerc":"0.21%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.37MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"9.97MB / 2.98MB","PIDs":"2"}
{"BlockIO":"253MB / 163MB","CPUPerc":"0.35%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.98%","MemUsage":"337.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"13.8MB / 10.7MB","PIDs":"71"}
{"BlockIO":"10.2MB / 2.09MB","CPUPerc":"2.56%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.36%","MemUsage":"425MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"10.6MB / 19.4MB","PIDs":"83"}
{"BlockIO":"25.8MB / 492kB","CPUPerc":"0.11%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"46kB / 56kB","PIDs":"64"}
{"BlockIO":"34.4MB / 21MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.57%","MemUsage":"45.42MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"1.33MB / 1.46MB","PIDs":"11"}
```

### 2027-01-02T01:19:24.534864+00:00

```sh
python3 tests/live_reservation_acceptance.py
```

```text
PASS: portfolio isolation; concurrent overlap 201/409; unauthorized cancellation refused; owner cancellation succeeded

exit_code=0
```

```text
2027-01-02T01:19:26.163122+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.10%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.77MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"14.8kB / 212kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.62MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"40.4kB / 33.4kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"0.21%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.32MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"10.2MB / 994kB","PIDs":"1"}
{"BlockIO":"31.9MB / 197MB","CPUPerc":"2.08%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"27.99%","MemUsage":"859.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.3MB / 86.9MB","PIDs":"161"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.09%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.52MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"49.7kB / 41.2kB","PIDs":"2"}
{"BlockIO":"16.2MB / 129MB","CPUPerc":"122.37%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.95%","MemUsage":"2.159GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"89.9MB / 28.2MB","PIDs":"543"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.36%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"11.3MB / 1.83MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.03%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 524kB","CPUPerc":"0.83%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.14%","MemUsage":"407.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"958kB / 485kB","PIDs":"66"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"3.53%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.43MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.1MB / 3.08MB","PIDs":"3"}
{"BlockIO":"253MB / 193MB","CPUPerc":"7.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.99%","MemUsage":"337.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"16.3MB / 11MB","PIDs":"70"}
{"BlockIO":"10.2MB / 5.3MB","CPUPerc":"100.18%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.29%","MemUsage":"498.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"12.6MB / 23MB","PIDs":"108"}
{"BlockIO":"25.8MB / 512kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"46.6kB / 56.3kB","PIDs":"64"}
{"BlockIO":"35.1MB / 23.9MB","CPUPerc":"0.77%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.58%","MemUsage":"46.31MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"1.53MB / 1.64MB","PIDs":"11"}
```

```text
2027-01-02T01:19:48.232709+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.06%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.77MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"15.6kB / 225kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.62MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"43.6kB / 36.3kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"12.3MB / 1.2MB","PIDs":"1"}
{"BlockIO":"31.9MB / 197MB","CPUPerc":"3.42%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"28.39%","MemUsage":"872.2MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.7MB / 87MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.52MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"56.6kB / 47kB","PIDs":"2"}
{"BlockIO":"16.2MB / 129MB","CPUPerc":"116.08%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.08%","MemUsage":"2.163GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"90.5MB / 33.9MB","PIDs":"538"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"13.5MB / 2.17MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 524kB","CPUPerc":"0.30%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.14%","MemUsage":"407.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.05MB / 549kB","PIDs":"65"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.5MB / 3.39MB","PIDs":"2"}
{"BlockIO":"253MB / 230MB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.01%","MemUsage":"338.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"19.4MB / 11.6MB","PIDs":"70"}
{"BlockIO":"14.7MB / 5.42MB","CPUPerc":"0.62%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.40%","MemUsage":"428.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"15MB / 27.4MB","PIDs":"83"}
{"BlockIO":"25.8MB / 520kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"47.4kB / 56.7kB","PIDs":"64"}
{"BlockIO":"35.2MB / 27.2MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.59%","MemUsage":"46.78MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"1.76MB / 1.85MB","PIDs":"11"}
```

### 2027-01-02T01:19:56.106248+00:00

```sh
docker logs --tail 10 pms-engine-application-simulator-1
```

```text
2027-01-02 01:17:42,562 INFO No free interval found in this cycle
2027-01-02 01:18:12,599 INFO No free interval found in this cycle
2027-01-02 01:18:42,616 INFO Created simulated reservation for APT-011 starting 2027-01-10
2027-01-02 01:19:12,621 INFO Cancelled simulated reservation for APT-018 starting 2027-01-10
2027-01-02 01:19:42,621 INFO Cancelled simulated reservation for APT-006 starting 2027-01-07

exit_code=0
```

```text
2027-01-02T01:20:10.311776+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.77MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"16.7kB / 273kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.62MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"43.7kB / 36.3kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.33MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"14.2MB / 1.39MB","PIDs":"1"}
{"BlockIO":"31.9MB / 197MB","CPUPerc":"0.34%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"28.57%","MemUsage":"877.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.8MB / 87MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.53MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"63.5kB / 52.7kB","PIDs":"2"}
{"BlockIO":"16.2MB / 130MB","CPUPerc":"115.89%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.80%","MemUsage":"2.154GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91MB / 38.7MB","PIDs":"541"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.18%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"15.5MB / 2.49MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 573kB","CPUPerc":"0.44%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.17%","MemUsage":"410.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.13MB / 608kB","PIDs":"65"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"2.23%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.4MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.9MB / 3.7MB","PIDs":"2"}
{"BlockIO":"254MB / 263MB","CPUPerc":"3.59%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.11%","MemUsage":"341.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"22.3MB / 12.1MB","PIDs":"70"}
{"BlockIO":"15.4MB / 9.77MB","CPUPerc":"0.97%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.52%","MemUsage":"517.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"17.3MB / 31.6MB","PIDs":"108"}
{"BlockIO":"25.8MB / 549kB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"47.9kB / 56.9kB","PIDs":"64"}
{"BlockIO":"35.4MB / 30.4MB","CPUPerc":"2.05%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.60%","MemUsage":"47.26MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"1.98MB / 2.04MB","PIDs":"11"}
```

### 2027-01-02T01:20:11.227695+00:00

```sh
python3 tests/live_override_acceptance.py
```

```text
{"manual_applied": true, "expired_exception_withheld": true, "normal_price_restored": true, "audit_preserved": "1"}

exit_code=0
```

### 2027-01-02T01:20:15.156602+00:00

```sh
python3 tests/cdc_smoke.py
```

```text
OK: reservation insert and cancellation emitted in order with the booking.v1 fields

exit_code=0
```

### 2027-01-02T01:20:15.244600+00:00

```sh
scripts/demo-compose config --images
```

```text
pms-platform-flink-history:0.1
pms-engine-application-price-history-projector
pms-engine-application-kafka-connect
postgres:16.9
infra-kinesis-kafka-bridge:latest
pms-engine-application-simulator
pms-platform-flink-history:0.1
pms-engine-application-api
pms-platform-flink-history:0.1
confluentinc/cp-zookeeper:7.6.1
confluentinc/cp-kafka:7.6.1
pms-platform-history:0.1
alpine:3.20
pms-engine-application-connect-init
confluentinc/cp-kafka:7.6.1
localstack/localstack:3.4

exit_code=0
```

### 2027-01-02T01:20:21.756855+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"6bb691c1b4c12a96e40a0c5915b09f26","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798852605794,"end-time":-1,"duration":215956,"state":"RUNNING","last-modification":1798852608027,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"fdeca0d0df7cb57de517b9a391266991","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798852601900,"end-time":-1,"duration":219850,"state":"RUNNING","last-modification":1798852605192,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

### 2027-01-02T01:20:22.953780+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-kafka-connect-1
```

```text
pms-engine-application-flink-taskmanager-1 2.151GiB / 3GiB 71.69% 109.55%
pms-engine-application-kafka-connect-1 410.5MiB / 7.75GiB 5.17% 0.90%

exit_code=0
```

```text
2027-01-02T01:20:31.914594+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.06%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.77MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"17.3kB / 281kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"57.6kB / 48.2kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"16.1MB / 1.54MB","PIDs":"1"}
{"BlockIO":"31.9MB / 197MB","CPUPerc":"0.41%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"28.65%","MemUsage":"880.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.9MB / 87MB","PIDs":"157"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"70.2kB / 58.3kB","PIDs":"2"}
{"BlockIO":"16.2MB / 130MB","CPUPerc":"107.92%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.76%","MemUsage":"2.153GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.5MB / 43.6MB","PIDs":"536"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"17.6MB / 2.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 573kB","CPUPerc":"0.33%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.17%","MemUsage":"410.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.21MB / 666kB","PIDs":"65"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11MB / 3.81MB","PIDs":"2"}
{"BlockIO":"254MB / 297MB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.13%","MemUsage":"341.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"25.2MB / 12.5MB","PIDs":"69"}
{"BlockIO":"17.1MB / 11.5MB","CPUPerc":"1.05%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.53%","MemUsage":"438.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"19.5MB / 35.7MB","PIDs":"83"}
{"BlockIO":"25.8MB / 549kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"48.6kB / 57.3kB","PIDs":"64"}
{"BlockIO":"35.4MB / 33.3MB","CPUPerc":"1.65%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.60%","MemUsage":"47.52MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.19MB / 2.23MB","PIDs":"11"}
```

### 2027-01-02T01:20:40.127233+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
{"job": "market-pulse-job", "id": "6bb691c1b4c12a96e40a0c5915b09f26", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 5, "in_progress": 0, "completed": 4, "failed": 1}, "latest_completed": {"className": "completed", "id": 399, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798852787992, "latest_ack_timestamp": 1798852788021, "checkpointed_size": 133555, "state_size": 170932, "end_to_end_duration": 29, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/6bb691c1b4c12a96e40a0c5915b09f26/chk-399", "discarded": false}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 53972, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 104, "read-records-complete": true, "write-records": 26, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 57850, "accumulated-busy-time": 711.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 58349, "accumulated-busy-time": 195.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 26107, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 26, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 57485, "accumulated-busy-time": 1084.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 58099, "accumulated-busy-time": 473.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 58093, "accumulated-busy-time": 431.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 58102, "accumulated-busy-time": 471.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 58079, "accumulated-busy-time": 445.0}}]}
{"job": "pms-price-engine", "id": "fdeca0d0df7cb57de517b9a391266991", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 5, "in_progress": 0, "completed": 4, "failed": 1}, "latest_completed": {"className": "completed", "id": 381, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798852785157, "latest_ack_timestamp": 1798852785918, "checkpointed_size": 230642, "state_size": 753934, "end_to_end_duration": 761, "alignment_buffered": 0, "processed_data": 171250, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/fdeca0d0df7cb57de517b9a391266991/chk-381", "discarded": false}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61313, "accumulated-busy-time": 62.0}}, {"name": "Source: apartment-segments -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61333, "accumulated-busy-time": 37.0}}, {"name": "Source: pricing-strategies -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61271, "accumulated-busy-time": 110.0}}, {"name": "Source: cost-definitions -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61240, "accumulated-busy-time": 142.0}}, {"name": "Source: cost-allocation-rules -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61250, "accumulated-busy-time": 119.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61283, "accumulated-busy-time": 100.0}}, {"name": "Source: company-cost-occurrences -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61341, "accumulated-busy-time": 33.0}}, {"name": "Source: owner-contracts -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61259, "accumulated-busy-time": 118.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 53972, "read-bytes-complete": true, "write-bytes": 105322, "write-bytes-complete": true, "read-records": 104, "read-records-complete": true, "write-records": 104, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61070, "accumulated-busy-time": 304.0}}, {"name": "Source: manual-overrides -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61287, "accumulated-busy-time": 76.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 240, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61091, "accumulated-busy-time": 359.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 240, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61038, "accumulated-busy-time": 415.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 160, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61028, "accumulated-busy-time": 498.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 320, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61086, "accumulated-busy-time": 388.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 240, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 61079, "accumulated-busy-time": 390.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 105482, "read-bytes-complete": true, "write-bytes": 2144409, "write-bytes-complete": true, "read-records": 104, "read-records-complete": true, "write-records": 376, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 60378, "accumulated-busy-time": 1038.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 2144569, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 376, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 55340, "accumulated-busy-time": 6126.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "149183698"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "90104104"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.06666666666666667"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

### 2027-01-02T01:20:53.078354+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"6bb691c1b4c12a96e40a0c5915b09f26","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798852605794,"end-time":-1,"duration":247277,"state":"RUNNING","last-modification":1798852608027,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"fdeca0d0df7cb57de517b9a391266991","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798852601900,"end-time":-1,"duration":251171,"state":"RUNNING","last-modification":1798852605192,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

### 2027-01-02T01:20:53.119537+00:00

```sh
docker logs --tail 35 pms-engine-application-flink-taskmanager-1
```

```text
2027-01-02 01:17:15,085 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-22
2027-01-02 01:17:16,246 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-8
2027-01-02 01:17:16,318 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/botocore/credentials.py:1252 Found credentials in environment variables.
2027-01-02 01:17:16,367 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:396 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:17:16,369 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:618 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.5', 29092)]>: Broker version identified as 2.6
2027-01-02 01:17:16,369 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:457 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:17:16,688 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:396 <BrokerConnection client_id=kafka-python-producer-1, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:17:16,689 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:457 <BrokerConnection client_id=kafka-python-producer-1, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:17:16,689 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:945 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 01:17:48,387 INFO  org.apache.flink.streaming.api.operators.AbstractStreamOperator [] - [booking-events.v1-0] Marking split idle
2027-01-02 01:18:16,359 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-14
2027-01-02 01:18:16,680 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-23
2027-01-02 01:18:35,442 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-10
2027-01-02 01:18:35,686 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-24
2027-01-02 01:18:36,103 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-9
2027-01-02 01:18:37,105 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-11
2027-01-02 01:18:37,688 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-13
2027-01-02 01:18:37,788 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-21
2027-01-02 01:18:38,124 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-5
2027-01-02 01:18:38,790 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-20
2027-01-02 01:18:39,115 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-3
2027-01-02 01:18:42,948 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-12
2027-01-02 01:18:42,949 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-15
2027-01-02 01:18:42,989 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-9
2027-01-02 01:18:42,989 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-4
2027-01-02 01:18:43,054 INFO  org.apache.flink.streaming.api.operators.AbstractStreamOperator [] - [booking-events.v1-0] Marking split not idle
2027-01-02 01:18:43,101 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-6
2027-01-02 01:18:44,279 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-13
2027-01-02 01:18:44,330 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-14
2027-01-02 01:18:44,336 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-7
2027-01-02 01:18:45,136 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-2
2027-01-02 01:19:15,078 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-3
2027-01-02 01:19:25,067 WARN  PythonWorker                                                 [] - /app/streaming/market-pulse-job/src/market_pulse_job/bookings_created.py:162 price_decision_not_found booking_id=96d8ec0a-389f-4fed-b863-39a9abd1e679 apartment_id=APT-003 target_date=2027-05-22 
2027-01-02 01:19:25,098 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-2
2027-01-02 01:19:58,050 WARN  PythonWorker                                                 [] - /app/streaming/market-pulse-job/src/market_pulse_job/bookings_created.py:162 price_decision_not_found booking_id=c642cfa1-7fe1-4c93-854d-73c4b6b5c8ba apartment_id=APT-001 target_date=3259-12-21 

exit_code=0
```

```text
2027-01-02T01:20:54.005005+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.12%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.77MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"18.4kB / 329kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"61.6kB / 51.4kB","PIDs":"1"}
{"BlockIO":"1.06MB / 7.73MB","CPUPerc":"4.99%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.38%","MemUsage":"64.34MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"17.8MB / 1.7MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"1.70%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"29.92%","MemUsage":"919.2MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89.8MB / 87.1MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"102.57%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"77kB / 64.1kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"114.21%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.71%","MemUsage":"2.151GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92MB / 48.9MB","PIDs":"541"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"10.48%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"19.4MB / 3.08MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 590kB","CPUPerc":"1.05%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.17%","MemUsage":"410.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.29MB / 722kB","PIDs":"64"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.14%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11MB / 3.81MB","PIDs":"2"}
{"BlockIO":"254MB / 328MB","CPUPerc":"34.63%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.33%","MemUsage":"348.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"27.9MB / 12.8MB","PIDs":"71"}
{"BlockIO":"18.2MB / 13.8MB","CPUPerc":"152.79%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"7.27%","MemUsage":"577MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"21.6MB / 39.4MB","PIDs":"125"}
{"BlockIO":"25.8MB / 561kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"49.2kB / 57.6kB","PIDs":"64"}
{"BlockIO":"35.5MB / 35.7MB","CPUPerc":"2.24%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.60%","MemUsage":"47.89MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.35MB / 2.36MB","PIDs":"11"}
```

### 2027-01-02T01:20:54.040120+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-market-rebuild-1
```

```text

Consumer group 'pms-market-rebuild-1' has no active members.

GROUP                TOPIC                  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
pms-market-rebuild-1 booking-events.v1      0          942             942             0               -               -               -
pms-market-rebuild-1 market-price-bridge.v1 0          466320          466328          8               -               -               -

exit_code=0
```

### 2027-01-02T01:21:07.245131+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator [{"id": "0.Source__market-price-bridge.currentOutputWatermark", "value": "1798852803255"}, {"id": "0.numRecordsOutPerSecond", "value": "1.0666666666666667"}, {"id": "0.Map__Filter___stream_key_by_map_operator.currentInputWatermark", "value": "1798852803255"}, {"id": "0.Source__market-price-bridge.numRecordsInPerSecond", "value": "4.266666666666667"}, {"id": "0.Source__market-price-bridge.split.market-price-bridge_v1-0.watermark.currentWatermark", "value": "1798852803255"}, {"id": "0.Source__market-price-bridge.numRecordsIn", "value": "952"}, {"id": "0.Map__Filter___stream_key_by_map_operator.numRecordsOut", "value": "238"}, {"id": "0.Source__market-price-bridge.numRecordsOutPerSecond", "value": "4.266666666666667"}, {"id": "0.numRecordsInPerSecond", "value": "4.266666666666667"}, {"id": "0.numRecordsIn", "value": "952"}, {"id": "0.Map__Filter___stream_key_by_map_operator.numRecordsInPerSecond", "value": "4.266666666666667"}, {"id": "0.Source__market-price-bridge.numRecordsInErrors", "value": "0"}, {"id": "0.Map__Filter___stream_key_by_map_operator.currentOutputWatermark", "value": "1798852803255"}, {"id": "0.Map__Filter___stream_key_by_map_operator.numRecordsOutPerSecond", "value": "1.0666666666666667"}, {"id": "0.numRecordsOut", "value": "238"}, {"id": "0.Map__Filter___stream_key_by_map_operator.numRecordsIn", "value": "952"}, {"id": "0.Source__market-price-bridge.numRecordsOut", "value": "952"}]
Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator) [{"id": "0.Filter___stream_key_by_map_operator.currentInputWatermark", "value": "1798852766667"}, {"id": "0.Source__booking-events.split.booking-events_v1-0.watermark.currentWatermark", "value": "1798852766667"}, {"id": "0._stream_key_by_map_operator.numRecordsInPerSecond", "value": "0.05"}, {"id": "0._stream_key_by_map_operator.numRecordsIn", "value": "7"}, {"id": "0.numRecordsOutPerSecond", "value": "0.08333333333333333"}, {"id": "0.Filter___stream_key_by_map_operator.numRecordsIn", "value": "7"}, {"id": "0.Filter___stream_key_by_map_operator.numRecordsOutPerSecond", "value": "0.03333333333333333"}, {"id": "0.Map.numRecordsOut", "value": "7"}, {"id": "0.Source__booking-events.numRecordsInPerSecond", "value": "0.05"}, {"id": "0._stream_key_by_map_operator.numRecordsOut", "value": "7"}, {"id": "0.Map.numRecordsIn", "value": "7"}, {"id": "0.numRecordsInPerSecond", "value": "0.05"}, {"id": "0.Source__booking-events.numRecordsInErrors", "value": "0"}, {"id": "0._stream_key_by_map_operator.currentInputWatermark", "value": "1798852766667"}, {"id": "0.Filter___stream_key_by_map_operator.currentOutputWatermark", "value": "1798852766667"}, {"id": "0.Map.currentInputWatermark", "value": "1798852766667"}, {"id": "0.numRecordsOut", "value": "11"}, {"id": "0.Map.numRecordsInPerSecond", "value": "0.05"}, {"id": "0.Source__booking-events.numRecordsOutPerSecond", "value": "0.05"}, {"id": "0.Source__booking-events.numRecordsOut", "value": "7"}, {"id": "0.Source__booking-events.numRecordsIn", "value": "7"}, {"id": "0.Filter___stream_key_by_map_operator.numRecordsOut", "value": "4"}, {"id": "0.Map.currentOutputWatermark", "value": "1798852766667"}, {"id": "0.numRecordsIn", "value": "7"}, {"id": "0.Source__booking-events.currentOutputWatermark", "value": "1798852766667"}, {"id": "0.Filter___stream_key_by_map_operator.numRecordsInPerSecond", "value": "0.05"}, {"id": "0._stream_key_by_map_operator.numRecordsOutPerSecond", "value": "0.05"}, {"id": "0._stream_key_by_map_operator.currentOutputWatermark", "value": "1798852766667"}, {"id": "0.Map.numRecordsOutPerSecond", "value": "0.05"}]
TumblingEventTimeWindows, Map -> Sink: Unnamed [{"id": "0.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.TumblingEventTimeWindows__Map.currentInputWatermark", "value": "1798852803255"}, {"id": "0.Sink__Unnamed.numRecordsOut", "value": "0"}, {"id": "0.currentInputWatermark", "value": "1798852803255"}, {"id": "0.TumblingEventTimeWindows__Map.numRecordsOutPerSecond", "value": "0.3"}, {"id": "0.Sink__Unnamed.numRecordsInPerSecond", "value": "0.3"}, {"id": "0.TumblingEventTimeWindows__Map.numRecordsInPerSecond", "value": "1.0666666666666667"}, {"id": "0.numRecordsInPerSecond", "value": "1.0666666666666667"}, {"id": "0.Sink__Unnamed.currentOutputWatermark", "value": "1798852803255"}, {"id": "0.TumblingEventTimeWindows__Map.numRecordsIn", "value": "238"}, {"id": "0.numRecordsIn", "value": "238"}, {"id": "0.Sink__Unnamed.numRecordsIn", "value": "36"}, {"id": "0.TumblingEventTimeWindows__Map.currentOutputWatermark", "value": "1798852803255"}, {"id": "0.Sink__Unnamed.currentInputWatermark", "value": "1798852803255"}, {"id": "0.TumblingEventTimeWindows__Map.numRecordsOut", "value": "36"}, {"id": "0.numRecordsOut", "value": "0"}, {"id": "0.Sink__Unnamed.numRecordsOutPerSecond", "value": "0.0"}]
KEYED PROCESS, async wait operator, _stream_key_by_map_operator [{"id": "0.numRecordsInPerSecond", "value": "0.05"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.numRecordsIn", "value": "7"}, {"id": "0.numRecordsOutPerSecond", "value": "0.03333333333333333"}, {"id": "0.numRecordsIn", "value": "7"}, {"id": "0.currentInputWatermark", "value": "1798852766667"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.currentInputWatermark", "value": "1798852766667"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.numRecordsOutPerSecond", "value": "0.03333333333333333"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.numRecordsInPerSecond", "value": "0.05"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.numRecordsOut", "value": "5"}, {"id": "0.numRecordsOut", "value": "5"}, {"id": "0.KEYED_PROCESS__async_wait_operator___stream_key_by_map_operator.currentOutputWatermark", "value": "1798852766667"}]
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) [{"id": "0.TumblingEventTimeWindows.numRecordsInPerSecond", "value": "0.016666666666666666"}, {"id": "0.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Map__Map.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.Map.numRecordsOut", "value": "6"}, {"id": "0.Map__Map.numRecordsOut", "value": "0"}, {"id": "0.Map.numRecordsIn", "value": "6"}, {"id": "0.numRecordsInPerSecond", "value": "0.016666666666666666"}, {"id": "0.Sink__Unnamed.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsOut", "value": "6"}, {"id": "0.Map.currentInputWatermark", "value": "1798852812771"}, {"id": "0.numRecordsOut", "value": "0"}, {"id": "0.Sink__Unnamed.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Sink__Unnamed.numRecordsOut", "value": "0"}, {"id": "0.Map.numRecordsInPerSecond", "value": "0.08333333333333333"}, {"id": "0.currentInputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsIn", "value": "6"}, {"id": "0.Sink__Unnamed.numRecordsInPerSecond", "value": "0.08333333333333333"}, {"id": "0.Map.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.numRecordsIn", "value": "0"}, {"id": "0.TumblingEventTimeWindows.currentInputWatermark", "value": "1798852812771"}, {"id": "0.numRecordsIn", "value": "6"}, {"id": "0.Sink__Unnamed.numRecordsIn", "value": "6"}, {"id": "0.Map__Map.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Sink__Unnamed.currentInputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.currentInputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsOutPerSecond", "value": "0.08333333333333333"}, {"id": "0.Map.numRecordsOutPerSecond", "value": "0.08333333333333333"}]
KEYED PROCESS, _stream_key_by_map_operator [{"id": "0.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.currentInputWatermark", "value": "1798852812771"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.numRecordsOut", "value": "4"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.numRecordsIn", "value": "4"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.numRecordsIn", "value": "4"}, {"id": "0.currentInputWatermark", "value": "1798852812771"}, {"id": "0.numRecordsOut", "value": "4"}, {"id": "0.KEYED_PROCESS___stream_key_by_map_operator.currentOutputWatermark", "value": "1798852812771"}]
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) [{"id": "0.TumblingEventTimeWindows.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Map__Map.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.Map.numRecordsOut", "value": "5"}, {"id": "0.Map__Map.numRecordsOut", "value": "0"}, {"id": "0.Map.numRecordsIn", "value": "5"}, {"id": "0.numRecordsInPerSecond", "value": "0.0"}, {"id": "0.Sink__Unnamed.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsOut", "value": "5"}, {"id": "0.Map.currentInputWatermark", "value": "1798852812771"}, {"id": "0.numRecordsOut", "value": "0"}, {"id": "0.Sink__Unnamed.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Sink__Unnamed.numRecordsOut", "value": "0"}, {"id": "0.Map.numRecordsInPerSecond", "value": "0.06666666666666667"}, {"id": "0.currentInputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsIn", "value": "4"}, {"id": "0.Sink__Unnamed.numRecordsInPerSecond", "value": "0.06666666666666667"}, {"id": "0.Map.currentOutputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.numRecordsIn", "value": "0"}, {"id": "0.TumblingEventTimeWindows.currentInputWatermark", "value": "1798852812771"}, {"id": "0.numRecordsIn", "value": "4"}, {"id": "0.Sink__Unnamed.numRecordsIn", "value": "5"}, {"id": "0.Map__Map.numRecordsOutPerSecond", "value": "0.0"}, {"id": "0.Sink__Unnamed.currentInputWatermark", "value": "1798852812771"}, {"id": "0.Map__Map.currentInputWatermark", "value": "1798852812771"}, {"id": "0.TumblingEventTimeWindows.numRecordsOutPerSecond", "value": "0.06666666666666667"}, {"id": "0.Map.numRecordsOutPerSecond", "value": "0.06666666666666667"}]

exit_code=0
```

### 2027-01-02T01:21:07.559268+00:00

```sh
docker exec pms-engine-application-localstack-1 awslocal dynamodb scan --table-name market_pulse_5min --filter-expression 'window_end > :v' --expression-attribute-values '{":v":{"S":"2027-01-02T00:00:00"}}' --select COUNT
```

```text
{
    "Count": 18,
    "ScannedCount": 4286,
    "ConsumedCapacity": null
}

exit_code=0
```

```text
2027-01-02T01:21:16.085423+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.81MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"19.5kB / 376kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"68.7kB / 57.5kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.14%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.75MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"18.7MB / 1.81MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.69%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"30.52%","MemUsage":"937.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.3MB / 87.1MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"102.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.55MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"83.8kB / 69.9kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"115.88%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.78%","MemUsage":"2.154GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.4MB / 51.8MB","PIDs":"544"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"3.47%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"20.4MB / 3.24MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 606kB","CPUPerc":"0.36%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.17%","MemUsage":"410.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.34MB / 760kB","PIDs":"64"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11MB / 3.82MB","PIDs":"2"}
{"BlockIO":"254MB / 345MB","CPUPerc":"16.72%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.73%","MemUsage":"360.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"29.2MB / 12.9MB","PIDs":"71"}
{"BlockIO":"18.2MB / 14.6MB","CPUPerc":"2.97%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.53%","MemUsage":"439.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"22.7MB / 41.5MB","PIDs":"83"}
{"BlockIO":"25.8MB / 573kB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"49.6kB / 57.9kB","PIDs":"64"}
{"BlockIO":"35.5MB / 39.9MB","CPUPerc":"0.27%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.61%","MemUsage":"48.12MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.47MB / 2.47MB","PIDs":"11"}
```

```text
2027-01-02T01:21:38.177089+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.19%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.82MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"20.1kB / 389kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"68.7kB / 57.5kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.95%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.75MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"20.3MB / 1.97MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.58%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"30.88%","MemUsage":"948.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.4MB / 87.2MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"101.33%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.56MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"90.5kB / 75.6kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"108.61%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.79%","MemUsage":"2.154GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.7MB / 55.6MB","PIDs":"543"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"22MB / 3.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"745kB / 606kB","CPUPerc":"0.51%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.41MB / 811kB","PIDs":"64"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11MB / 3.85MB","PIDs":"2"}
{"BlockIO":"254MB / 371MB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.79%","MemUsage":"393MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"31.5MB / 13.1MB","PIDs":"73"}
{"BlockIO":"18.2MB / 16.1MB","CPUPerc":"0.78%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.58%","MemUsage":"443.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"24.5MB / 44.6MB","PIDs":"83"}
{"BlockIO":"25.8MB / 573kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"50.2kB / 58.2kB","PIDs":"64"}
{"BlockIO":"35.6MB / 45.6MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.61%","MemUsage":"48.38MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.65MB / 2.63MB","PIDs":"11"}
```

```text
2027-01-02T01:22:00.277703+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.86MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"21kB / 432kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"78.8kB / 66.4kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.33%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.75MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"21.8MB / 2.1MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.42%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"30.81%","MemUsage":"946.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.8MB / 87.2MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"104.39%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.57MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"97kB / 81.1kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"107.60%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"71.78%","MemUsage":"2.153GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.3MB / 60MB","PIDs":"541"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.45%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"23.6MB / 3.78MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 623kB","CPUPerc":"0.44%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.49MB / 870kB","PIDs":"63"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"4.00%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11MB / 3.85MB","PIDs":"2"}
{"BlockIO":"254MB / 401MB","CPUPerc":"1.67%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.80%","MemUsage":"393.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"33.8MB / 13.3MB","PIDs":"72"}
{"BlockIO":"18.2MB / 17.7MB","CPUPerc":"1.17%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.60%","MemUsage":"444.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"26.4MB / 48MB","PIDs":"83"}
{"BlockIO":"25.8MB / 586kB","CPUPerc":"0.11%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"50.8kB / 58.6kB","PIDs":"64"}
{"BlockIO":"35.7MB / 51.2MB","CPUPerc":"2.54%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.61%","MemUsage":"48.64MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.84MB / 2.79MB","PIDs":"11"}
```

### 2027-01-02T01:22:05.751068+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'latest'"'"':s['"'"'windows'"'"'][0] if s['"'"'windows'"'"'] else None,'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "latest": {"avg_price_eur": 175.52880081300816, "min_price_eur": 128.27, "window_end": "2027-01-02T01:20:00+00:00", "sample_count": 25, "window_start": "2027-01-02T01:15:00+00:00", "segment_key": "Barcelona/Eixample|apartment|1", "max_price_eur": 220.18}, "average": null}, {"zone": "Gr\u00e0cia", "latest": {"avg_price_eur": 120.04696428571427, "min_price_eur": 105.69, "window_end": "2027-01-02T01:20:00+00:00", "sample_count": 9, "window_start": "2027-01-02T01:15:00+00:00", "segment_key": "Barcelona/Gr\u00e0cia|apartment|1", "max_price_eur": 136.01}, "average": null}]

exit_code=0
```

### 2027-01-02T01:22:05.787804+00:00

```sh
docker logs --tail 8 pms-engine-application-simulator-1
```

```text
2027-01-02 01:18:12,599 INFO No free interval found in this cycle
2027-01-02 01:18:42,616 INFO Created simulated reservation for APT-011 starting 2027-01-10
2027-01-02 01:19:12,621 INFO Cancelled simulated reservation for APT-018 starting 2027-01-10
2027-01-02 01:19:42,621 INFO Cancelled simulated reservation for APT-006 starting 2027-01-07
2027-01-02 01:20:12,631 INFO No free interval found in this cycle
2027-01-02 01:20:42,643 INFO Created simulated reservation for APT-018 starting 2027-01-24
2027-01-02 01:21:12,654 INFO Created simulated reservation for APT-004 starting 2027-01-16
2027-01-02 01:21:42,670 INFO Created simulated reservation for APT-005 starting 2027-01-11

exit_code=0
```

### 2027-01-02T01:22:06.664816+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:242283

exit_code=0
```

### 2027-01-02T01:22:06.754125+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms-price-history-bronze-v1|242219

exit_code=0
```

```text
2027-01-02T01:22:21.961163+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.86MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"21.7kB / 445kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"81.9kB / 69.3kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.76MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"22.7MB / 2.22MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.49%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"30.88%","MemUsage":"948.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.9MB / 87.2MB","PIDs":"157"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"101.43%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.57MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"104kB / 87.2kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"107.13%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.15%","MemUsage":"2.165GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.5MB / 62.3MB","PIDs":"541"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.14%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"24.6MB / 3.95MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 639kB","CPUPerc":"0.41%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.54MB / 910kB","PIDs":"63"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11.1MB / 3.88MB","PIDs":"2"}
{"BlockIO":"254MB / 417MB","CPUPerc":"21.74%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.32%","MemUsage":"378.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"35.1MB / 13.5MB","PIDs":"72"}
{"BlockIO":"18.4MB / 17.9MB","CPUPerc":"26.73%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.08%","MemUsage":"482.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"27.5MB / 49.9MB","PIDs":"99"}
{"BlockIO":"25.8MB / 598kB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"51.2kB / 58.8kB","PIDs":"64"}
{"BlockIO":"35.7MB / 54.8MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.61%","MemUsage":"48.74MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"2.95MB / 2.89MB","PIDs":"11"}
```

### 2027-01-02T01:22:40.023923+00:00

```sh
scripts/demo-compose build flink-jobmanager
```

```text
 Image pms-platform-flink-history:0.2 Building 
#1 [internal] load local bake definitions
#1 reading from stdin 613B done
#1 DONE 0.0s

#2 [internal] load build definition from Dockerfile
#2 transferring dockerfile: 648B done
#2 DONE 0.0s

#3 [internal] load metadata for docker.io/library/pms-flink-pyflink:2.3.0
#3 DONE 0.0s

#4 [internal] load .dockerignore
#4 transferring context: 103B done
#4 DONE 0.0s

#5 [internal] load build context
#5 transferring context: 3.28kB done
#5 DONE 0.0s

#6 [1/5] FROM docker.io/library/pms-flink-pyflink:2.3.0@sha256:229139a8bd67edeb215af83913593bc81f2848ad6936e0b979671c0b6c21081f
#6 resolve docker.io/library/pms-flink-pyflink:2.3.0@sha256:229139a8bd67edeb215af83913593bc81f2848ad6936e0b979671c0b6c21081f done
#6 DONE 0.1s

#7 [2/5] COPY infra/flink/patch_price_history_in_sink.py /tmp/patch_price_history.py
#7 DONE 0.0s

#8 [3/5] RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.3' &&     /app/.venv/bin/python /tmp/patch_price_history.py && rm /tmp/patch_price_history.py
#8 0.628 Resolved 1 package in 244ms
#8 0.755 Prepared 1 package in 125ms
#8 0.763 Installed 1 package in 8ms
#8 0.763  + kafka-python==2.2.3
#8 DONE 0.8s

#9 [4/5] COPY infra/flink/patch_market_window_weights.py /tmp/patch_market_weights.py
#9 DONE 0.0s

#10 [5/5] RUN /app/.venv/bin/python /tmp/patch_market_weights.py && rm /tmp/patch_market_weights.py
#10 DONE 0.1s

#11 exporting to image
#11 exporting layers 0.1s done
#11 exporting manifest sha256:9f8b3a39e35638fc986f97bb541242051b4a546bd78ed98f3319b7b6799e179b 0.0s done
#11 exporting config sha256:8cfb7f72ef1f30fa19fecf38f42e5d757c19718852368cb7b2a4ee7e6f356289
#11 exporting config sha256:8cfb7f72ef1f30fa19fecf38f42e5d757c19718852368cb7b2a4ee7e6f356289 0.0s done
#11 exporting attestation manifest sha256:9e2941b05dff1918fe6f79f39318570c4f98d00c17e0a76715b37ba8176c1ed1 0.0s done
#11 exporting manifest list sha256:b678df48778a2774c765f9a4d0b0c80c60e35af27251c191d91fe4811b7c24fd 0.0s done
#11 naming to docker.io/library/pms-platform-flink-history:0.2 done
#11 unpacking to docker.io/library/pms-platform-flink-history:0.2 0.1s done
#11 DONE 0.3s

#12 resolving provenance for metadata file
#12 DONE 0.0s
 Image pms-platform-flink-history:0.2 Built 

exit_code=0
```

```text
2027-01-02T01:22:44.039085+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.9MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"22.8kB / 492kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"87kB / 73.5kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.08%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.76MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"24MB / 2.37MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.30%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"31.02%","MemUsage":"952.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91MB / 87.3MB","PIDs":"157"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"101.25%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.58MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"111kB / 93.1kB","PIDs":"2"}
{"BlockIO":"16.2MB / 131MB","CPUPerc":"111.10%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.55%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.9MB / 65.7MB","PIDs":"543"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.35%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"26MB / 4.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 676kB","CPUPerc":"1.86%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.61MB / 963kB","PIDs":"62"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11.1MB / 3.91MB","PIDs":"2"}
{"BlockIO":"254MB / 443MB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.88%","MemUsage":"365.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"37.1MB / 13.7MB","PIDs":"70"}
{"BlockIO":"18.4MB / 20.9MB","CPUPerc":"1.07%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.61%","MemUsage":"445.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"29.1MB / 52.8MB","PIDs":"83"}
{"BlockIO":"25.8MB / 623kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"51.8kB / 59.2kB","PIDs":"64"}
{"BlockIO":"35.7MB / 59.3MB","CPUPerc":"4.24%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.62%","MemUsage":"48.99MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.12MB / 3.04MB","PIDs":"11"}
```

### 2027-01-02T01:23:01.873966+00:00

```sh
docker run --rm --network none --memory 512m -v /Users/morad/Projects/pms-engine-application/tests/check_market_window_weights.py:/test.py:ro pms-platform-flink-history:0.2 /app/.venv/bin/python /test.py
```

```text
hostname: Temporary failure in name resolution
PASS: weighted mean=188, sample_size_total=10 in result and DynamoDB item; accumulator unchanged

exit_code=0
```

```text
2027-01-02T01:23:06.119908+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"22.5MB / 8.64MB","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.68%","MemUsage":"53.9MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"23.3kB / 501kB","PIDs":"2"}
{"BlockIO":"17MB / 705kB","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.41%","MemUsage":"32.63MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"87kB / 73.5kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.97%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.76MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"25.2MB / 2.5MB","PIDs":"1"}
{"BlockIO":"31.9MB / 198MB","CPUPerc":"0.32%","Container":"a35c85d12b1319a4ccc322d3573636d8acd7e27b82d00159d0acca3e171f878b","ID":"a35c85d12b13","MemPerc":"31.21%","MemUsage":"958.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.4MB / 87.3MB","PIDs":"159"}
{"BlockIO":"2.98MB / 0B","CPUPerc":"101.21%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"118kB / 98.9kB","PIDs":"2"}
{"BlockIO":"16.2MB / 132MB","CPUPerc":"108.13%","Container":"c1c57c2d0a8abf3f9d6fb75b1a7321e1288066d1406e900c97ced627e7face2c","ID":"c1c57c2d0a8a","MemPerc":"72.22%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.3MB / 69.1MB","PIDs":"542"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"27.3MB / 4.43MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 709kB","CPUPerc":"0.27%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.68MB / 1.01MB","PIDs":"62"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.39MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11.1MB / 3.93MB","PIDs":"2"}
{"BlockIO":"254MB / 467MB","CPUPerc":"0.08%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.89%","MemUsage":"365.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"38.9MB / 13.9MB","PIDs":"69"}
{"BlockIO":"18.4MB / 22.4MB","CPUPerc":"0.79%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.61%","MemUsage":"445.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"30.5MB / 55.3MB","PIDs":"83"}
{"BlockIO":"25.8MB / 651kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"52.3kB / 59.5kB","PIDs":"64"}
{"BlockIO":"35.7MB / 63.6MB","CPUPerc":"0.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.62%","MemUsage":"49.15MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.27MB / 3.16MB","PIDs":"11"}
```

### 2027-01-02T01:23:07.373104+00:00

```sh
scripts/demo-compose stop --timeout 5 market-kafka-simulator simulator payment-replay-mirror
```

```text
 Container pms-engine-application-payment-replay-mirror-1 Stopping 
 Container pms-engine-application-simulator-1 Stopping 
 Container pms-engine-application-market-kafka-simulator-1 Stopping 
 Container pms-engine-application-payment-replay-mirror-1 Stopped 
 Container pms-engine-application-market-kafka-simulator-1 Stopped 
 Container pms-engine-application-simulator-1 Stopped 

exit_code=0
```

### 2027-01-02T01:23:10.907184+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-weights-price fdeca0d0df7cb57de517b9a391266991 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "fdeca0d0df7cb57de517b9a391266991" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job fdeca0d0df7cb57de517b9a391266991.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-weights-price/savepoint-fdeca0-690c4ffcc825

exit_code=0
```

### 2027-01-02T01:23:11.948487+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-weights-market 6bb691c1b4c12a96e40a0c5915b09f26 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "6bb691c1b4c12a96e40a0c5915b09f26" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job 6bb691c1b4c12a96e40a0c5915b09f26.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-weights-market/savepoint-6bb691-6b407e3faeb0

exit_code=0
```

### 2027-01-02T01:23:35.661103+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 120 flink-jobmanager
```

```text
time="2027-01-02T02:23:24+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-jobmanager-1 Recreate 
 Container pms-engine-application-flink-jobmanager-1 Recreated 
 Container pms-engine-application-flink-jobmanager-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Started 
 Container pms-engine-application-flink-jobmanager-1 Waiting 
 Container pms-engine-application-flink-jobmanager-1 Healthy 

exit_code=0
```

### 2027-01-02T01:23:36.289072+00:00

```sh
scripts/demo-compose up -d --no-deps flink-taskmanager
```

```text
time="2027-01-02T02:23:35+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-taskmanager-1 Recreate 
 Container pms-engine-application-flink-taskmanager-1 Recreated 
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Started 

exit_code=0
```

### 2027-01-02T01:23:45.394562+00:00

```sh
scripts/demo-compose run --rm --no-deps -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-weights-price/savepoint-fdeca0-690c4ffcc825 -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-weights-market/savepoint-6bb691-6b407e3faeb0 flink-submit
```

```text
time="2027-01-02T02:23:36+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-submit-run-28fbacc6e68a Creating 
 Container pms-engine-application-flink-submit-run-28fbacc6e68a Created 
Restoring pms-price-engine from file:/checkpoints/acceptance-20270102-weights-price/savepoint-fdeca0-690c4ffcc825
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "flink_job_starting", "timestamp": "2027-01-02T01:23:40.537523Z", "level": "info"}
Job has been submitted with JobID 0acb27f8bbec626e3f04af21ec9b8186
Restoring market-pulse-job from file:/checkpoints/acceptance-20270102-weights-market/savepoint-6bb691-6b407e3faeb0
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "market_pulse_job_starting", "timestamp": "2027-01-02T01:23:44.363499Z", "level": "info"}
Job has been submitted with JobID c1d5860a7c844ebe5a38b3b0bd3692d3

exit_code=0
```

```text
2027-01-02T01:24:30.977317+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"13.4MB / 127MB","CPUPerc":"9.89%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"56.59%","MemUsage":"1.698GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"86.8MB / 967kB","PIDs":"328"}
{"BlockIO":"4.55MB / 196MB","CPUPerc":"1.41%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"26.82%","MemUsage":"823.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.7MB / 86.7MB","PIDs":"156"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.26%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.77MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"25.6MB / 2.56MB","PIDs":"1"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.24%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"27.6MB / 4.52MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 823kB","CPUPerc":"1.33%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.77MB / 1.1MB","PIDs":"61"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"3.47%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.87%","MemUsage":"69.41MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"11.2MB / 4.02MB","PIDs":"2"}
{"BlockIO":"255MB / 474MB","CPUPerc":"2.89%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.00%","MemUsage":"368.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"39.4MB / 14MB","PIDs":"71"}
{"BlockIO":"18.4MB / 23.4MB","CPUPerc":"2.42%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.65%","MemUsage":"448.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"31.3MB / 56.4MB","PIDs":"83"}
{"BlockIO":"25.8MB / 745kB","CPUPerc":"0.19%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"56.1kB / 60.7kB","PIDs":"64"}
{"BlockIO":"35.8MB / 64.3MB","CPUPerc":"1.36%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.62%","MemUsage":"49.29MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.34MB / 3.23MB","PIDs":"11"}
```

### 2027-01-02T01:24:33.133392+00:00

```sh
scripts/demo-compose up -d --no-deps payment-replay-mirror market-kafka-simulator simulator
```

```text
time="2027-01-02T02:24:33+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-market-kafka-simulator-1 Starting 
 Container pms-engine-application-simulator-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Starting 
 Container pms-engine-application-simulator-1 Started 
 Container pms-engine-application-market-kafka-simulator-1 Started 
 Container pms-engine-application-payment-replay-mirror-1 Started 

exit_code=0
```

### 2027-01-02T01:24:33.245950+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"c1d5860a7c844ebe5a38b3b0bd3692d3","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798853024839,"end-time":-1,"duration":48396,"state":"RUNNING","last-modification":1798853027096,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"0acb27f8bbec626e3f04af21ec9b8186","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798853021041,"end-time":-1,"duration":52194,"state":"RUNNING","last-modification":1798853024185,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

### 2027-01-02T01:24:33.301560+00:00

```sh
docker inspect pms-engine-application-flink-taskmanager-1 --format 'image={{.Config.Image}} memory_limit={{.HostConfig.Memory}}'
```

```text
image=pms-platform-flink-history:0.2 memory_limit=3221225472

exit_code=0
```

### 2027-01-02T01:24:44.009060+00:00

```sh
python3 tests/pricing_today.py
```

```text
OK: today (2027-01-02) has current prices for all 30 demo apartments

exit_code=0
```

### 2027-01-02T01:24:45.831198+00:00

```sh
node --experimental-vm-modules tests/ui_today.cjs
```

```text
(node:24217) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: today prices or agreed booking rates rendered for all 30 apartments in both portfolios

exit_code=0
```

### 2027-01-02T01:24:45.964488+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/apartments/APT-001/price-history?property_manager_id=1&target_date=2027-01-02&limit=30'"'"')); print(json.dumps({'"'"'points'"'"':len(d['"'"'points'"'"']),'"'"'latest'"'"':d['"'"'points'"'"'][-1] if d['"'"'points'"'"'] else None}))'
```

```text
{"points": 30, "latest": {"decided_at": "2027-01-02T01:24:34.180174+00:00", "suggested_price_eur": 166.18}}

exit_code=0
```

### 2027-01-02T01:24:48.018677+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.06GiB / 3GiB 68.68% 12.55%
pms-engine-application-lakehouse-consumer-1 64.76MiB / 768MiB 8.43% 0.17%

exit_code=0
```

```text
2027-01-02T01:24:52.075404+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"19.18%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"68.70%","MemUsage":"2.061GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.3MB / 4.79MB","PIDs":"399"}
{"BlockIO":"4.55MB / 196MB","CPUPerc":"2.15%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.31%","MemUsage":"839.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.2MB / 86.8MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.18%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.45%","MemUsage":"35.96MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"9.69kB / 48.3kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.04MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"2.89kB / 1.5kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"2.78%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.77MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"26.9MB / 2.68MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.22%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.41MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"9.29kB / 7.16kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"4.75%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"29.1MB / 4.74MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"750kB / 840kB","CPUPerc":"1.21%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.84MB / 1.14MB","PIDs":"60"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.19%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.84MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.4MB / 5.92MB","PIDs":"4"}
{"BlockIO":"255MB / 497MB","CPUPerc":"17.78%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.06%","MemUsage":"370.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"41.7MB / 17.1MB","PIDs":"72"}
{"BlockIO":"18.4MB / 23.6MB","CPUPerc":"6.88%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.65%","MemUsage":"448.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"32.9MB / 59.4MB","PIDs":"83"}
{"BlockIO":"25.8MB / 758kB","CPUPerc":"0.10%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"57kB / 61kB","PIDs":"64"}
{"BlockIO":"35.8MB / 66.6MB","CPUPerc":"0.99%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.9MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.56MB / 3.46MB","PIDs":"11"}
```

```text
2027-01-02T01:25:14.158562+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"16.90%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"70.40%","MemUsage":"2.112GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.7MB / 7.52MB","PIDs":"474"}
{"BlockIO":"4.55MB / 196MB","CPUPerc":"1.37%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.34%","MemUsage":"839.8MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.2MB / 86.8MB","PIDs":"160"}
{"BlockIO":"0B / 0B","CPUPerc":"2.32%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.45%","MemUsage":"36.04MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"10.8kB / 95.5kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.07MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"6.97kB / 4.8kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"1.49%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.77MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"28MB / 2.81MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.41MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"15.8kB / 12.7kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.42%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"30.2MB / 4.94MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 840kB","CPUPerc":"0.73%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.9MB / 1.18MB","PIDs":"60"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"6.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.79MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.4MB / 5.95MB","PIDs":"2"}
{"BlockIO":"255MB / 517MB","CPUPerc":"0.42%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.05%","MemUsage":"370.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"43.3MB / 17.3MB","PIDs":"72"}
{"BlockIO":"18.4MB / 25.7MB","CPUPerc":"2.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.65%","MemUsage":"448.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"34.2MB / 61.7MB","PIDs":"83"}
{"BlockIO":"25.8MB / 758kB","CPUPerc":"0.13%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"57.6kB / 61.3kB","PIDs":"64"}
{"BlockIO":"35.9MB / 68.5MB","CPUPerc":"0.32%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.62%","MemUsage":"49.52MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.69MB / 3.58MB","PIDs":"11"}
```

```text
2027-01-02T01:25:36.284705+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"15.44%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"70.74%","MemUsage":"2.122GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88MB / 10.9MB","PIDs":"486"}
{"BlockIO":"4.55MB / 196MB","CPUPerc":"2.44%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.08%","MemUsage":"831.8MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.3MB / 86.8MB","PIDs":"159"}
{"BlockIO":"0B / 0B","CPUPerc":"0.19%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.45%","MemUsage":"36.05MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"11.3kB / 105kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.07MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"12kB / 9kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"0.13%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.43%","MemUsage":"64.77MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"29.3MB / 2.93MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.12%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.42MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"22.8kB / 18.7kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.17%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"31.6MB / 5.19MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 856kB","CPUPerc":"0.80%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"1.97MB / 1.24MB","PIDs":"60"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.14%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.78MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.4MB / 5.98MB","PIDs":"2"}
{"BlockIO":"255MB / 543MB","CPUPerc":"1.19%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.06%","MemUsage":"370.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"45.2MB / 17.5MB","PIDs":"72"}
{"BlockIO":"18.4MB / 27MB","CPUPerc":"2.03%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.76%","MemUsage":"457MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"35.8MB / 64.5MB","PIDs":"83"}
{"BlockIO":"25.8MB / 774kB","CPUPerc":"0.08%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"58.2kB / 61.7kB","PIDs":"64"}
{"BlockIO":"35.9MB / 70.9MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.61MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"3.86MB / 3.72MB","PIDs":"11"}
```

### 2027-01-02T01:25:40.213483+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T01:25:40.354359+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'latest'"'"':s['"'"'windows'"'"'][0] if s['"'"'windows'"'"'] else None,'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "latest": {"sample_size_total": 734, "avg_price_eur": 179.29134877384192, "min_price_eur": 146.01, "window_end": "2027-01-02T01:25:00+00:00", "sample_count": 29, "window_start": "2027-01-02T01:20:00+00:00", "segment_key": "Barcelona/Eixample|apartment|1", "max_price_eur": 217.66}, "average": null}, {"zone": "Gr\u00e0cia", "latest": {"sample_size_total": 138, "avg_price_eur": 120.50695652173913, "min_price_eur": 111.8, "window_end": "2027-01-02T01:25:00+00:00", "sample_count": 6, "window_start": "2027-01-02T01:20:00+00:00", "segment_key": "Barcelona/Gr\u00e0cia|apartment|1", "max_price_eur": 132}, "average": null}]

exit_code=0
```

```text
2027-01-02T01:25:58.388995+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"15.59%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"71.73%","MemUsage":"2.152GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.6MB / 15.1MB","PIDs":"488"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"1.24%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"26.91%","MemUsage":"826.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.7MB / 86.9MB","PIDs":"158"}
{"BlockIO":"0B / 0B","CPUPerc":"0.16%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.45%","MemUsage":"36.09MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"12.4kB / 152kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.07MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"12.1kB / 9.08kB","PIDs":"1"}
{"BlockIO":"1.1MB / 7.73MB","CPUPerc":"15.79%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"13.50%","MemUsage":"103.7MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"30.8MB / 3.08MB","PIDs":"2"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"29.8kB / 24.6kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"5.65%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"33.2MB / 5.48MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 872kB","CPUPerc":"0.59%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.05MB / 1.29MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.13%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.4MB / 5.99MB","PIDs":"2"}
{"BlockIO":"255MB / 573MB","CPUPerc":"57.40%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.07%","MemUsage":"370.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"47.5MB / 17.7MB","PIDs":"72"}
{"BlockIO":"18.4MB / 28.8MB","CPUPerc":"6.53%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.76%","MemUsage":"457.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"37.6MB / 67.8MB","PIDs":"83"}
{"BlockIO":"25.8MB / 786kB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"58.6kB / 61.9kB","PIDs":"64"}
{"BlockIO":"36.3MB / 74.7MB","CPUPerc":"3.49%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.71MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.04MB / 3.88MB","PIDs":"11"}
```

```text
2027-01-02T01:26:20.516423+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"6.57%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"71.40%","MemUsage":"2.142GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.8MB / 17.4MB","PIDs":"494"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.81%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"26.98%","MemUsage":"828.8MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.8MB / 86.9MB","PIDs":"158"}
{"BlockIO":"0B / 0B","CPUPerc":"0.17%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.45%","MemUsage":"36.1MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"13.1kB / 165kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.31MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"15.3kB / 12kB","PIDs":"1"}
{"BlockIO":"1.16MB / 7.73MB","CPUPerc":"0.19%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.44%","MemUsage":"64.83MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"31.7MB / 3.22MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.17%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"36.2kB / 30.1kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.63%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"34.1MB / 5.64MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 872kB","CPUPerc":"1.30%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.1MB / 1.34MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"10.11%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.5MB / 6.01MB","PIDs":"2"}
{"BlockIO":"255MB / 590MB","CPUPerc":"28.70%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"13.25%","MemUsage":"407.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"48.8MB / 17.9MB","PIDs":"74"}
{"BlockIO":"18.4MB / 30MB","CPUPerc":"1.79%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.76%","MemUsage":"457.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"38.7MB / 69.7MB","PIDs":"83"}
{"BlockIO":"25.8MB / 811kB","CPUPerc":"0.16%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"59.2kB / 62.3kB","PIDs":"64"}
{"BlockIO":"36.3MB / 78.8MB","CPUPerc":"4.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.77MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.15MB / 3.98MB","PIDs":"11"}
```

### 2027-01-02T01:26:31.773554+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T01:26:31.912195+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [734, null, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [138, null, null], "average": null}]

exit_code=0
```

```text
2027-01-02T01:26:41.962470+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 128MB","CPUPerc":"112.83%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"71.56%","MemUsage":"2.147GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"89.3MB / 21.2MB","PIDs":"495"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.84%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.02%","MemUsage":"830.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.9MB / 86.9MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.20%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.13MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"14.1kB / 212kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.31MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"18.5kB / 15kB","PIDs":"1"}
{"BlockIO":"1.16MB / 7.73MB","CPUPerc":"0.69%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.44%","MemUsage":"64.84MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"33.2MB / 3.36MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.10%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.44MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"43kB / 35.8kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"1.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"35.7MB / 5.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 889kB","CPUPerc":"0.59%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.17MB / 1.39MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.09%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.5MB / 6.04MB","PIDs":"2"}
{"BlockIO":"255MB / 617MB","CPUPerc":"14.67%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"13.00%","MemUsage":"399.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"51MB / 18.1MB","PIDs":"74"}
{"BlockIO":"18.4MB / 31MB","CPUPerc":"1.41%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.91%","MemUsage":"469.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"40.5MB / 72.9MB","PIDs":"83"}
{"BlockIO":"25.8MB / 823kB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"102.9MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"59.8kB / 62.6kB","PIDs":"64"}
{"BlockIO":"36.3MB / 84.3MB","CPUPerc":"4.31%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.91MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.32MB / 4.12MB","PIDs":"11"}
```

### 2027-01-02T01:26:54.610354+00:00

```sh
docker exec pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -c 'import boto3,json; from boto3.dynamodb.conditions import Key; d=boto3.resource('"'"'dynamodb'"'"',endpoint_url='"'"'http://localstack:4566'"'"',region_name='"'"'eu-west-1'"'"',aws_access_key_id='"'"'test'"'"',aws_secret_access_key='"'"'test'"'"'); print(json.dumps({table:d.Table(table).query(KeyConditionExpression=Key('"'"'apartment_id'"'"').eq(apt),ScanIndexForward=False,Limit=1).get('"'"'Items'"'"') for table,apt in [('"'"'bookings_created_5min'"'"','"'"'APT-011'"'"'),('"'"'bookings_cancelled_5min'"'"','"'"'APT-018'"'"')]},default=str))'
```

```text
{"bookings_created_5min": [{"apartment_id": "APT-011", "profit_sample_count": "1", "window_end": "2027-01-02T01:20:00+00:00", "unresolved_cost_count": "0", "window_start": "2027-01-02T01:15:00+00:00", "booking_count": "1", "avg_profit_eur": "130.26"}], "bookings_cancelled_5min": [{"apartment_id": "APT-018", "cancelled_count": "1", "window_start": "2027-01-02T01:15:00+00:00", "window_end": "2027-01-02T01:20:00+00:00"}]}

exit_code=0
```

### 2027-01-02T01:26:56.661608+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.165GiB / 3GiB 72.16% 106.89%
pms-engine-application-lakehouse-consumer-1 65.43MiB / 768MiB 8.52% 0.07%

exit_code=0
```

```text
2027-01-02T01:27:04.038311+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 130MB","CPUPerc":"105.99%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.21%","MemUsage":"2.166GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"89.7MB / 25MB","PIDs":"492"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.42%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.28%","MemUsage":"838MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.3MB / 87MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.14MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"14.6kB / 221kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.85%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"32.3kB / 26.9kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.73MB","CPUPerc":"0.08%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.41MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"34.5MB / 3.48MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.45MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"49.8kB / 41.6kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"37.1MB / 6.12MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 905kB","CPUPerc":"0.59%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.24MB / 1.44MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.5MB / 6.07MB","PIDs":"2"}
{"BlockIO":"255MB / 640MB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.08%","MemUsage":"371.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"53MB / 18.3MB","PIDs":"71"}
{"BlockIO":"18.4MB / 31.2MB","CPUPerc":"69.71%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.91%","MemUsage":"469.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"42MB / 75.7MB","PIDs":"83"}
{"BlockIO":"25.8MB / 823kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"60.3kB / 62.9kB","PIDs":"64"}
{"BlockIO":"36.3MB / 88.6MB","CPUPerc":"1.10%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"49.97MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.48MB / 4.26MB","PIDs":"11"}
```

```text
2027-01-02T01:27:26.113051+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 130MB","CPUPerc":"123.51%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.81%","MemUsage":"2.184GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"90.1MB / 28.9MB","PIDs":"493"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.38%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.27%","MemUsage":"837.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.4MB / 87MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"15.8kB / 269kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"32.3kB / 26.9kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"3.41%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"36MB / 3.62MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.45MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"56.8kB / 47.5kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"5.76%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"38.7MB / 6.37MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"758kB / 926kB","CPUPerc":"0.54%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.31MB / 1.49MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"3.80%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.5MB / 6.07MB","PIDs":"2"}
{"BlockIO":"255MB / 667MB","CPUPerc":"21.39%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.11%","MemUsage":"371.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"55.3MB / 18.5MB","PIDs":"71"}
{"BlockIO":"18.4MB / 35.2MB","CPUPerc":"6.33%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.91%","MemUsage":"469.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"43.9MB / 79MB","PIDs":"83"}
{"BlockIO":"25.8MB / 836kB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"60.8kB / 63.2kB","PIDs":"64"}
{"BlockIO":"36.3MB / 92.9MB","CPUPerc":"0.50%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.02MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.61MB / 4.37MB","PIDs":"11"}
```

## Interpretation recorded during acceptance

The initial live UI test (`tests/ui.cjs`) was obsolete: jsdom does not execute the ES-module entry script automatically. `tests/ui_session.cjs` now loads the actual modules in a shared DOM VM context; the current acceptance script validates English labels, 10x7 grid, navigation and direct-route reloads. This is a functional DOM harness, not a visual browser audit. A first harness version closed the DOM with requests in flight; request draining and interval cleanup corrected the test teardown. Both failure and correction outputs are retained above.

The first today-price check was intentionally before starting market generation and failed on freshness. After controlled startup and market generation, all 30 apartments passed in both API and rendered calendar. A separate future-night check initially ran before the first future-night tick, then passed after that tick. These timings are not hidden by seeding fictitious prices.

The controlled shutdown initially used an overly short simultaneous five-second stop. Kafka subsequently hit ZooKeeper NodeExists at broker registration. Waiting for the old ephemeral session to expire and retrying brought Kafka up without deleting data. The canonical service now has a 60-second graceful stop, and the on-demand runbook stops Kafka before ZooKeeper. A second orderly rehearsal is pending final metrics verification.

Strategy probe: APT-001 advanced to version 6 with target margin 0.26 and discount 0.04. A new market event alone did not expose a matching price within the bounded 15-second check; the API correctly suppressed the old version. An explicit `UPDATE pms.payment_lines SET updated_at=now()` caused recalculation. Original parameter values (margin 0.25, discount 0.04) were restored as version 7, with the same explicit refresh used to recover its price. No monetary cost amounts changed. This remains a real acceptance gap, not an automatic recalculation fix. The reproducible probe lives in `tests/live_rule_acceptance.py`; its `market_tick()` invokes the upstream synthetic event builders via the platform script and publishes one real demo tick.

Temporary override probe: APT-002 received an audited EUR 1.00 manager exception for the current night, expiring after 40 seconds. It applied successfully, was withheld after expiry, and a new market tick restored the ordinary price. The expired record and audit row are retained as demo evidence. Concurrent reservation tests left cancelled fixtures; no active guest booking was deleted.

Both autonomous creation and cancellation were observed in the simulator logs. APT-011's created window ended at 01:20Z with booking_count=1, profit_sample_count=1 and unresolved_cost_count=0; APT-018's cancellation window ended at 01:20Z with cancelled_count=1. These verify the engine window tables, not new UI charts for booking-vs-price performance.

The deployed image 0.1 did not emit `sample_size_total`, despite the local reference source containing that field. The platform image 0.2 now explicitly patches the existing result/sink to expose the already-accumulated weight. The accumulator remains a five-element tuple and the graph is unchanged; both jobs restored from fresh savepoints on 0.2. The image-level fixture verified rates 80 and 200 with weights 1 and 9 yield 188, with weight 10 persisted in the DynamoDB item. The patch changes only the platform image, not the reference checkout.

A first corrected window ending 01:25Z contained sample_size_total=734 for Eixample and 138 for Gracia. Three new contiguous windows are required for an accepted 15-minute average. Those averages cover the segment's market observations across target nights; they are not a selected-night-only comparable-set metric.

### 2027-01-02T01:27:34.083617+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [734, null, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [138, null, null], "average": null}]

exit_code=0
```

```text
2027-01-02T01:27:48.183671+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 130MB","CPUPerc":"120.89%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.73%","MemUsage":"2.182GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"90.4MB / 31.4MB","PIDs":"494"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.87%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.70%","MemUsage":"851MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.8MB / 87.1MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"16.5kB / 282kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"46.2kB / 38.9kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"36.8MB / 3.73MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.46MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"63.5kB / 53.3kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.13%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"39.6MB / 6.51MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 926kB","CPUPerc":"0.32%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.35MB / 1.52MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.88%","MemUsage":"69.77MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.6MB / 6.1MB","PIDs":"2"}
{"BlockIO":"255MB / 681MB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.09%","MemUsage":"371.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"56.5MB / 18.6MB","PIDs":"71"}
{"BlockIO":"18.4MB / 36MB","CPUPerc":"0.69%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.91%","MemUsage":"469.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"44.9MB / 80.8MB","PIDs":"83"}
{"BlockIO":"25.8MB / 848kB","CPUPerc":"0.18%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"61.4kB / 63.6kB","PIDs":"64"}
{"BlockIO":"36.3MB / 96.4MB","CPUPerc":"1.84%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.1MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.74MB / 4.49MB","PIDs":"11"}
```

```text
2027-01-02T01:28:10.268933+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 130MB","CPUPerc":"108.97%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"73.03%","MemUsage":"2.191GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"90.8MB / 35.3MB","PIDs":"496"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.32%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.76%","MemUsage":"852.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.9MB / 87.1MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"17.3kB / 325kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"49.3kB / 41.8kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"1.44%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"38.4MB / 3.85MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.46MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"70.3kB / 59kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"41.2MB / 6.76MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 942kB","CPUPerc":"0.40%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.42MB / 1.57MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.6MB / 6.13MB","PIDs":"2"}
{"BlockIO":"255MB / 708MB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.19%","MemUsage":"374.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"58.8MB / 18.8MB","PIDs":"71"}
{"BlockIO":"18.4MB / 36.2MB","CPUPerc":"0.86%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.91%","MemUsage":"469.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"46.7MB / 84.1MB","PIDs":"83"}
{"BlockIO":"25.8MB / 860kB","CPUPerc":"0.04%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"61.8kB / 63.8kB","PIDs":"64"}
{"BlockIO":"36.3MB / 99.2MB","CPUPerc":"1.68%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.13MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"4.91MB / 4.63MB","PIDs":"11"}
```

```text
2027-01-02T01:28:31.987956+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 130MB","CPUPerc":"106.01%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.26%","MemUsage":"2.168GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.2MB / 38.9MB","PIDs":"493"}
{"BlockIO":"4.55MB / 197MB","CPUPerc":"0.54%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.85%","MemUsage":"855.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89MB / 87.1MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"18kB / 338kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"49.3kB / 41.8kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.08%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"39.8MB / 3.98MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.47MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"76.9kB / 64.7kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"42.7MB / 6.99MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 958kB","CPUPerc":"0.28%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.49MB / 1.62MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"5.43%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.76MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.6MB / 6.16MB","PIDs":"2"}
{"BlockIO":"255MB / 732MB","CPUPerc":"1.78%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.15%","MemUsage":"373.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"60.9MB / 19MB","PIDs":"71"}
{"BlockIO":"18.4MB / 39.3MB","CPUPerc":"1.78%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.92%","MemUsage":"469.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"48.4MB / 87.1MB","PIDs":"83"}
{"BlockIO":"25.8MB / 860kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"62.4kB / 64.2kB","PIDs":"64"}
{"BlockIO":"36.3MB / 102MB","CPUPerc":"0.83%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.22MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.05MB / 4.76MB","PIDs":"11"}
```

### 2027-01-02T01:28:41.520372+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [734, null, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [138, null, null], "average": null}]

exit_code=0
```

### 2027-01-02T01:28:42.974080+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.167GiB / 3GiB 72.22% 113.95%
pms-engine-application-lakehouse-consumer-1 65.42MiB / 768MiB 8.52% 1.67%

exit_code=0
```

```text
2027-01-02T01:28:54.066564+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 131MB","CPUPerc":"122.66%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.53%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.7MB / 43.7MB","PIDs":"493"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.92%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.56%","MemUsage":"877.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89.4MB / 87.2MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.10%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"19.1kB / 385kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"52.5kB / 44.8kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"3.74%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"41.5MB / 4.15MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.48MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"83.7kB / 70.4kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"6.80%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"44.5MB / 7.27MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 963kB","CPUPerc":"0.44%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.56MB / 1.67MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.09%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.7MB / 6.17MB","PIDs":"2"}
{"BlockIO":"255MB / 763MB","CPUPerc":"22.94%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.18%","MemUsage":"374.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"63.5MB / 19.3MB","PIDs":"73"}
{"BlockIO":"18.4MB / 41.2MB","CPUPerc":"35.99%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.39%","MemUsage":"506.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"50.4MB / 90.8MB","PIDs":"99"}
{"BlockIO":"25.8MB / 872kB","CPUPerc":"0.10%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"63kB / 64.5kB","PIDs":"64"}
{"BlockIO":"36.3MB / 105MB","CPUPerc":"1.42%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.29MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.24MB / 4.92MB","PIDs":"11"}
```

```text
2027-01-02T01:29:16.150638+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 131MB","CPUPerc":"107.97%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.54%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.1MB / 46.1MB","PIDs":"494"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.25%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.67%","MemUsage":"880.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89.5MB / 87.2MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.05%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"20.2kB / 432kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"57.7kB / 49.1kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.41MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"42.4MB / 4.25MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.48MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"90.5kB / 76.2kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.08%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"45.5MB / 7.44MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 979kB","CPUPerc":"0.44%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.30%","MemUsage":"420.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.62MB / 1.71MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.7MB / 6.19MB","PIDs":"2"}
{"BlockIO":"255MB / 780MB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.19%","MemUsage":"374.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"64.9MB / 19.4MB","PIDs":"73"}
{"BlockIO":"18.4MB / 42.2MB","CPUPerc":"0.55%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.92%","MemUsage":"470MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"51.6MB / 92.9MB","PIDs":"83"}
{"BlockIO":"25.8MB / 885kB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"63.4kB / 64.8kB","PIDs":"64"}
{"BlockIO":"36.3MB / 106MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.63%","MemUsage":"50.32MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.35MB / 5.02MB","PIDs":"11"}
```

```text
2027-01-02T01:29:38.223877+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 131MB","CPUPerc":"110.24%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.40%","MemUsage":"2.172GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.4MB / 49.5MB","PIDs":"495"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.51%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.73%","MemUsage":"882.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89.6MB / 87.2MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.18%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.18MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"20.9kB / 446kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"64.7kB / 55.2kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"43.7MB / 4.4MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"97.9kB / 82.6kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"46.9MB / 7.69MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 999kB","CPUPerc":"0.31%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.30%","MemUsage":"420.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.68MB / 1.77MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.7MB / 6.22MB","PIDs":"2"}
{"BlockIO":"256MB / 806MB","CPUPerc":"0.16%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"13.12%","MemUsage":"403.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"66.8MB / 19.6MB","PIDs":"74"}
{"BlockIO":"18.4MB / 44.3MB","CPUPerc":"0.70%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.92%","MemUsage":"470.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"53.2MB / 95.7MB","PIDs":"83"}
{"BlockIO":"25.8MB / 885kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"64kB / 65.1kB","PIDs":"64"}
{"BlockIO":"36.3MB / 109MB","CPUPerc":"2.04%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.64%","MemUsage":"50.41MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.52MB / 5.17MB","PIDs":"11"}
```

```text
2027-01-02T01:30:00.303803+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 132MB","CPUPerc":"105.66%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.48%","MemUsage":"2.175GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.9MB / 53.7MB","PIDs":"494"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.29%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.02%","MemUsage":"891.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90MB / 87.3MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.21MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"21.8kB / 488kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"64.8kB / 55.3kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.20%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"45.2MB / 4.53MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"105kB / 88.4kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.35%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"48.5MB / 7.98MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.02MB","CPUPerc":"0.40%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.30%","MemUsage":"420.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.76MB / 1.82MB","PIDs":"59"}
{"BlockIO":"4.99MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.7MB / 6.22MB","PIDs":"2"}
{"BlockIO":"256MB / 836MB","CPUPerc":"27.66%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"13.12%","MemUsage":"403.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"69.1MB / 19.8MB","PIDs":"74"}
{"BlockIO":"18.7MB / 45.4MB","CPUPerc":"0.80%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.93%","MemUsage":"470.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"55MB / 98.9MB","PIDs":"83"}
{"BlockIO":"25.8MB / 897kB","CPUPerc":"0.11%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"64.6kB / 65.5kB","PIDs":"64"}
{"BlockIO":"36.3MB / 112MB","CPUPerc":"0.07%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.64%","MemUsage":"50.49MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.7MB / 5.32MB","PIDs":"11"}
```

### 2027-01-02T01:30:12.062666+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [734, null, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00", "2027-01-01T18:55:00+00:00"], "weights": [138, null, null], "average": null}]

exit_code=0
```

### 2027-01-02T01:30:12.903549+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-ui-price-history-v1
```

```text

GROUP                   TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                              HOST            CLIENT-ID
pms-ui-price-history-v1 price-decision-events.v1 0          246384          246384          0               kafka-python-2.2.15-6f950292-9726-46ff-a887-7afccf0a81d4 /172.19.0.10    kafka-python-2.2.15

exit_code=0
```

```text
2027-01-02T01:30:21.984715+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 132MB","CPUPerc":"117.11%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.70%","MemUsage":"2.181GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.2MB / 56.8MB","PIDs":"493"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.76%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.52%","MemUsage":"907MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.1MB / 87.3MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.21MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"22.4kB / 502kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"74kB / 63.3kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"4.56%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"46.4MB / 4.68MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.09%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.55MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"111kB / 94kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"8.16%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"49.8MB / 8.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.02MB","CPUPerc":"1.21%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.30%","MemUsage":"420.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.83MB / 1.87MB","PIDs":"59"}
{"BlockIO":"5.35MB / 0B","CPUPerc":"0.09%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.8MB / 6.25MB","PIDs":"2"}
{"BlockIO":"256MB / 859MB","CPUPerc":"27.02%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.20%","MemUsage":"374.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"70.9MB / 20MB","PIDs":"72"}
{"BlockIO":"19.2MB / 47.4MB","CPUPerc":"82.39%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.89%","MemUsage":"547MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"56.4MB / 101MB","PIDs":"103"}
{"BlockIO":"25.8MB / 909kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"65kB / 65.7kB","PIDs":"64"}
{"BlockIO":"36.3MB / 114MB","CPUPerc":"2.21%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.64%","MemUsage":"50.58MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"5.86MB / 5.46MB","PIDs":"11"}
```

```text
2027-01-02T01:30:44.062942+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 132MB","CPUPerc":"111.64%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.22%","MemUsage":"2.166GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.7MB / 59.9MB","PIDs":"495"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.30%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.53%","MemUsage":"907.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.2MB / 87.3MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.23MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"23.5kB / 549kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"77.2kB / 66.3kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"1.01%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"47.6MB / 4.81MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.56MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"118kB / 99.9kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"1.79%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"51.1MB / 8.44MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.04MB","CPUPerc":"0.94%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.30%","MemUsage":"420.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.9MB / 1.92MB","PIDs":"59"}
{"BlockIO":"5.35MB / 0B","CPUPerc":"3.62%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.8MB / 6.28MB","PIDs":"2"}
{"BlockIO":"256MB / 885MB","CPUPerc":"6.61%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.22%","MemUsage":"375.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"72.8MB / 20.2MB","PIDs":"72"}
{"BlockIO":"19.2MB / 47.5MB","CPUPerc":"1.40%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.93%","MemUsage":"470.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"58MB / 104MB","PIDs":"83"}
{"BlockIO":"25.8MB / 922kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.1MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"65.6kB / 66.1kB","PIDs":"64"}
{"BlockIO":"36.3MB / 116MB","CPUPerc":"0.57%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.64%","MemUsage":"50.96MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.02MB / 5.59MB","PIDs":"11"}
```

```text
2027-01-02T01:31:06.141142+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 133MB","CPUPerc":"107.98%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.37%","MemUsage":"2.171GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94MB / 63.3MB","PIDs":"497"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"0.29%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.24%","MemUsage":"898.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.6MB / 87.4MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.17%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.25MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"24.2kB / 562kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"90.4kB / 78kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.13%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"48.8MB / 4.94MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.56MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"125kB / 106kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.14%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"52.3MB / 8.62MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.05MB","CPUPerc":"0.31%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.32%","MemUsage":"422.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"2.96MB / 1.96MB","PIDs":"59"}
{"BlockIO":"5.35MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.8MB / 6.31MB","PIDs":"2"}
{"BlockIO":"256MB / 905MB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.21%","MemUsage":"375.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"74.5MB / 20.4MB","PIDs":"74"}
{"BlockIO":"19.2MB / 49.5MB","CPUPerc":"0.67%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.93%","MemUsage":"470.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"59.3MB / 107MB","PIDs":"83"}
{"BlockIO":"25.8MB / 922kB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"66.2kB / 66.4kB","PIDs":"64"}
{"BlockIO":"45.3MB / 120MB","CPUPerc":"1.74%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.65%","MemUsage":"51.22MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.15MB / 5.71MB","PIDs":"11"}
```

```text
2027-01-02T01:31:28.239252+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 133MB","CPUPerc":"106.44%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.49%","MemUsage":"2.175GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.5MB / 67.7MB","PIDs":"493"}
{"BlockIO":"4.55MB / 198MB","CPUPerc":"1.81%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.25%","MemUsage":"898.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"90.7MB / 87.4MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.06%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.29MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"25kB / 605kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"90.5kB / 78.1kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.42%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"50.5MB / 5.08MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.57MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"132kB / 111kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"54.2MB / 8.91MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.06MB","CPUPerc":"0.28%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.32%","MemUsage":"422.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.03MB / 2.02MB","PIDs":"59"}
{"BlockIO":"5.35MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.8MB / 6.31MB","PIDs":"2"}
{"BlockIO":"256MB / 935MB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.22%","MemUsage":"375.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"77MB / 20.6MB","PIDs":"74"}
{"BlockIO":"19.2MB / 50.3MB","CPUPerc":"0.57%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"61.3MB / 110MB","PIDs":"83"}
{"BlockIO":"25.8MB / 934kB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"66.6kB / 66.7kB","PIDs":"64"}
{"BlockIO":"45.3MB / 126MB","CPUPerc":"1.78%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.65%","MemUsage":"51.35MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.33MB / 5.86MB","PIDs":"11"}
```

### 2027-01-02T01:31:33.304928+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00"], "weights": [846, 734, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00"], "weights": [189, 138, null], "average": null}]

exit_code=0
```

### 2027-01-02T01:31:34.348084+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1
```

```text
pms-engine-application-flink-taskmanager-1 2.172GiB / 3GiB 72.41% 116.95%

exit_code=0
```

```text
2027-01-02T01:31:50.319962+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 134MB","CPUPerc":"112.35%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.32%","MemUsage":"2.17GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.9MB / 71MB","PIDs":"495"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"0.36%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.26%","MemUsage":"898.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.1MB / 87.5MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.3MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"25.7kB / 618kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"95.6kB / 82.4kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"2.57%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"51.6MB / 5.19MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.58MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"139kB / 117kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"5.37%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"55.6MB / 9.13MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.07MB","CPUPerc":"3.73%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.32%","MemUsage":"422.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.1MB / 2.07MB","PIDs":"59"}
{"BlockIO":"5.35MB / 0B","CPUPerc":"3.82%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.89%","MemUsage":"70.7MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"14.9MB / 6.34MB","PIDs":"2"}
{"BlockIO":"256MB / 955MB","CPUPerc":"16.26%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.24%","MemUsage":"376.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"78.7MB / 20.8MB","PIDs":"74"}
{"BlockIO":"19.2MB / 50.5MB","CPUPerc":"5.34%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"63MB / 113MB","PIDs":"83"}
{"BlockIO":"25.8MB / 946kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"67.2kB / 67kB","PIDs":"64"}
{"BlockIO":"45.3MB / 130MB","CPUPerc":"1.33%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.65%","MemUsage":"51.47MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.49MB / 6MB","PIDs":"11"}
```

### 2027-01-02T01:31:54.637107+00:00

```sh
sh -n scripts/demo-compose
```

```text

exit_code=0
```

### 2027-01-02T01:31:54.709063+00:00

```sh
python3 -m py_compile scripts/monitor_demo_resources.py tests/live_rule_acceptance.py tests/live_override_acceptance.py tests/live_reservation_acceptance.py tests/live_metrics_acceptance.py tests/live_history_acceptance.py infra/flink/patch_market_window_weights.py
```

```text

exit_code=0
```

### 2027-01-02T01:31:58.026965+00:00

```sh
node --experimental-vm-modules tests/ui_acceptance.cjs
```

```text
(node:24619) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: live English UI, 10x7 grid, navigation and direct-route reloads

exit_code=0
```

### 2027-01-02T01:31:58.385453+00:00

```sh
docker exec -i pms-engine-application-api-1 python -
```

```text
OK: stale and unsafe recommendations are withheld; valid manual exceptions remain available

exit_code=0
```

### 2027-01-02T01:31:58.470822+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select apartment_id,version,target_margin,competitiveness_discount from pms.pricing_strategies where apartment_id='"'"'APT-001'"'"' order by version desc limit 1; select count(*) from pms.manual_overrides where apartment_id='"'"'APT-002'"'"' and target_date=current_date and valid_until>now();'
```

```text
APT-001|7|0.2500|0.0400
0

exit_code=0
```

```text
2027-01-02T01:32:12.019800+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 134MB","CPUPerc":"107.05%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.25%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.3MB / 75.1MB","PIDs":"494"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"0.64%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.26%","MemUsage":"898.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.2MB / 87.5MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.34MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"26.8kB / 666kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"98.8kB / 85.4kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"53.2MB / 5.35MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"145kB / 123kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.46%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"57MB / 9.35MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.09MB","CPUPerc":"0.47%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.34%","MemUsage":"424MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.16MB / 2.11MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.86MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.6MB / 10.7MB","PIDs":"2"}
{"BlockIO":"257MB / 983MB","CPUPerc":"5.27%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.73%","MemUsage":"391MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"81.5MB / 27.5MB","PIDs":"80"}
{"BlockIO":"19.2MB / 55.1MB","CPUPerc":"30.13%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.43%","MemUsage":"510MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"64.6MB / 116MB","PIDs":"99"}
{"BlockIO":"25.8MB / 946kB","CPUPerc":"0.20%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"67.7kB / 67.3kB","PIDs":"64"}
{"BlockIO":"45.4MB / 135MB","CPUPerc":"0.05%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.65%","MemUsage":"51.85MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.76MB / 6.32MB","PIDs":"11"}
```

```text
2027-01-02T01:32:34.088166+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 134MB","CPUPerc":"108.23%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.09%","MemUsage":"2.163GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.7MB / 78.2MB","PIDs":"495"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"0.29%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.26%","MemUsage":"899MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.3MB / 87.5MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.65%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.4MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"27.9kB / 713kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.46%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.33MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"102kB / 88.3kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.89%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"54.4MB / 5.46MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"152kB / 129kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.07%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"58.3MB / 9.55MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.11MB","CPUPerc":"1.57%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.34%","MemUsage":"424.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.22MB / 2.16MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.87MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.7MB / 10.7MB","PIDs":"2"}
{"BlockIO":"257MB / 1GB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.27%","MemUsage":"376.8MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"83.3MB / 27.7MB","PIDs":"78"}
{"BlockIO":"19.2MB / 56.2MB","CPUPerc":"0.51%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"66MB / 119MB","PIDs":"83"}
{"BlockIO":"25.8MB / 958kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"68.2kB / 67.6kB","PIDs":"64"}
{"BlockIO":"45.4MB / 139MB","CPUPerc":"0.50%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.65%","MemUsage":"51.93MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"6.89MB / 6.43MB","PIDs":"11"}
```

```text
2027-01-02T01:32:56.163244+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 134MB","CPUPerc":"106.55%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.66%","MemUsage":"2.18GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.2MB / 83MB","PIDs":"493"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"0.26%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.27%","MemUsage":"899.2MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.8MB / 87.6MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.06%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.39MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"28.3kB / 722kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"102kB / 88.4kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.06%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"56.1MB / 5.61MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"159kB / 134kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.12%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"60.1MB / 9.84MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.11MB","CPUPerc":"0.36%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.34%","MemUsage":"424.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.29MB / 2.21MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"3.51%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.87MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.7MB / 10.7MB","PIDs":"2"}
{"BlockIO":"257MB / 1.03GB","CPUPerc":"0.13%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.27%","MemUsage":"377MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"85.9MB / 27.9MB","PIDs":"77"}
{"BlockIO":"19.2MB / 58.5MB","CPUPerc":"0.59%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"68.1MB / 122MB","PIDs":"83"}
{"BlockIO":"25.8MB / 971kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"68.8kB / 67.9kB","PIDs":"64"}
{"BlockIO":"45.4MB / 144MB","CPUPerc":"1.90%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.06MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.07MB / 6.59MB","PIDs":"11"}
```

```text
2027-01-02T01:33:18.248314+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 135MB","CPUPerc":"116.17%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.53%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.6MB / 87.1MB","PIDs":"494"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"1.53%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.27%","MemUsage":"899.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.8MB / 87.6MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.45MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"29.4kB / 769kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"108kB / 93.5kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"2.43%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.42MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"57.7MB / 5.76MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"165kB / 140kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"4.20%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"61.8MB / 10.1MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.13MB","CPUPerc":"0.36%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.34%","MemUsage":"424.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.37MB / 2.27MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.85MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.7MB / 10.8MB","PIDs":"2"}
{"BlockIO":"257MB / 1.06GB","CPUPerc":"15.15%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.28%","MemUsage":"377.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"88.3MB / 28.1MB","PIDs":"77"}
{"BlockIO":"19.2MB / 59.7MB","CPUPerc":"2.43%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"70MB / 126MB","PIDs":"83"}
{"BlockIO":"25.8MB / 983kB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"69.3kB / 68.3kB","PIDs":"64"}
{"BlockIO":"45.4MB / 148MB","CPUPerc":"0.91%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.07MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.26MB / 6.75MB","PIDs":"11"}
```

### 2027-01-02T01:33:30.458954+00:00

```sh
npm run test:breakdown
```

```text

> test:breakdown
> node tests/price_breakdown.cjs

OK: price breakdown, costs, drivers, channels, booked-rate distinction, pending and escaping

exit_code=0
```

### 2027-01-02T01:33:30.504756+00:00

```sh
git diff --check
```

```text

exit_code=0
```

```text
2027-01-02T01:33:40.322336+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 135MB","CPUPerc":"106.52%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.51%","MemUsage":"2.175GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.9MB / 88.9MB","PIDs":"495"}
{"BlockIO":"4.55MB / 199MB","CPUPerc":"0.38%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.27%","MemUsage":"899.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"91.9MB / 87.6MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.46MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"30kB / 782kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"117kB / 102kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.07%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"58.4MB / 5.88MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"172kB / 146kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"62.6MB / 10.3MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.15MB","CPUPerc":"0.39%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.37%","MemUsage":"425.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.42MB / 2.3MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.85MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.7MB / 10.8MB","PIDs":"2"}
{"BlockIO":"257MB / 1.08GB","CPUPerc":"0.09%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.27%","MemUsage":"377MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"89.3MB / 28.2MB","PIDs":"77"}
{"BlockIO":"19.2MB / 60.9MB","CPUPerc":"67.27%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"70.9MB / 127MB","PIDs":"83"}
{"BlockIO":"25.8MB / 983kB","CPUPerc":"0.08%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"69.8kB / 68.5kB","PIDs":"64"}
{"BlockIO":"45.4MB / 150MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.12MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.35MB / 6.84MB","PIDs":"11"}
```

```text
2027-01-02T01:34:02.011558+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 135MB","CPUPerc":"106.65%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.41%","MemUsage":"2.172GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"97.4MB / 93.2MB","PIDs":"495"}
{"BlockIO":"4.55MB / 200MB","CPUPerc":"0.48%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.32%","MemUsage":"900.8MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"92.4MB / 87.7MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.17%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.51MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"31.1kB / 829kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"117kB / 102kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.07%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"59.9MB / 6.01MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"179kB / 152kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"64.2MB / 10.5MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.15MB","CPUPerc":"0.29%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.37%","MemUsage":"425.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.49MB / 2.36MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"5.01%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.86MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.7MB / 10.8MB","PIDs":"2"}
{"BlockIO":"257MB / 1.11GB","CPUPerc":"1.48%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.28%","MemUsage":"377.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"91.6MB / 28.5MB","PIDs":"76"}
{"BlockIO":"19.2MB / 62.3MB","CPUPerc":"0.64%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"72.7MB / 131MB","PIDs":"83"}
{"BlockIO":"25.8MB / 995kB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"70.3kB / 68.9kB","PIDs":"64"}
{"BlockIO":"45.4MB / 153MB","CPUPerc":"0.73%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.21MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.54MB / 6.99MB","PIDs":"11"}
```

```text
2027-01-02T01:34:24.088345+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.3MB / 135MB","CPUPerc":"123.03%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.23%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"97.7MB / 96.2MB","PIDs":"494"}
{"BlockIO":"7.19MB / 200MB","CPUPerc":"0.34%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.40%","MemUsage":"903MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"92.5MB / 87.7MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.09%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.51MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"31.5kB / 838kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"123kB / 107kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.15%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"61.1MB / 6.15MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"186kB / 158kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"2.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"65.5MB / 10.8MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"762kB / 1.17MB","CPUPerc":"0.37%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.37%","MemUsage":"425.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.56MB / 2.4MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.86MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.8MB / 10.8MB","PIDs":"2"}
{"BlockIO":"257MB / 1.13GB","CPUPerc":"0.47%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.28%","MemUsage":"377.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"93.4MB / 28.6MB","PIDs":"76"}
{"BlockIO":"19.2MB / 63.6MB","CPUPerc":"0.72%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.94%","MemUsage":"471.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"74.1MB / 133MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.01MB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"70.9kB / 69.2kB","PIDs":"64"}
{"BlockIO":"45.4MB / 155MB","CPUPerc":"1.79%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.29MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.69MB / 7.12MB","PIDs":"11"}
```

### 2027-01-02T01:34:28.240608+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; d=json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id=1'"'"')); print(json.dumps([{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'ends'"'"':[w['"'"'window_end'"'"'] for w in s['"'"'windows'"'"'][:3]],'"'"'weights'"'"':[w.get('"'"'sample_size_total'"'"') for w in s['"'"'windows'"'"'][:3]],'"'"'average'"'"':s['"'"'average_15m_eur'"'"']} for s in d['"'"'segments'"'"']],default=str))'
```

```text
[{"zone": "Eixample", "ends": ["2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00"], "weights": [846, 734, null], "average": null}, {"zone": "Gr\u00e0cia", "ends": ["2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00", "2027-01-02T01:20:00+00:00"], "weights": [189, 138, null], "average": null}]

exit_code=0
```

```text
2027-01-02T01:34:46.160953+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.4MB / 136MB","CPUPerc":"115.50%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.25%","MemUsage":"2.167GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"98.2MB / 99.9MB","PIDs":"493"}
{"BlockIO":"7.19MB / 200MB","CPUPerc":"1.15%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.40%","MemUsage":"903.2MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"92.8MB / 87.8MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.55MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"32.7kB / 885kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"137kB / 119kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"1.44%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"62.5MB / 6.3MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.08%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"193kB / 164kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"2.46%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"66.9MB / 11MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.18MB","CPUPerc":"0.40%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.37%","MemUsage":"425.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.63MB / 2.46MB","PIDs":"59"}
{"BlockIO":"10.7MB / 0B","CPUPerc":"0.08%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.92%","MemUsage":"72.87MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.8MB / 10.9MB","PIDs":"2"}
{"BlockIO":"257MB / 1.16GB","CPUPerc":"8.64%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.29%","MemUsage":"377.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"95.4MB / 28.8MB","PIDs":"76"}
{"BlockIO":"19.2MB / 65.5MB","CPUPerc":"1.78%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.95%","MemUsage":"471.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"75.8MB / 136MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.02MB","CPUPerc":"0.07%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"71.3kB / 69.5kB","PIDs":"64"}
{"BlockIO":"45.4MB / 158MB","CPUPerc":"2.29%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.36MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.86MB / 7.28MB","PIDs":"11"}
```

```text
2027-01-02T01:35:08.234457+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.4MB / 137MB","CPUPerc":"113.00%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.57%","MemUsage":"2.177GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"98.4MB / 102MB","PIDs":"495"}
{"BlockIO":"7.19MB / 200MB","CPUPerc":"1.41%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.40%","MemUsage":"903.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"93MB / 87.8MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.07%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.56MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"33.4kB / 899kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"147kB / 128kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.51%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"63.3MB / 6.4MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"200kB / 169kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.15%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"67.7MB / 11.2MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.2MB","CPUPerc":"0.33%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.67MB / 2.49MB","PIDs":"59"}
{"BlockIO":"12.4MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.94%","MemUsage":"74.46MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.8MB / 10.9MB","PIDs":"2"}
{"BlockIO":"257MB / 1.17GB","CPUPerc":"9.07%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"13.21%","MemUsage":"405.7MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"96.6MB / 29MB","PIDs":"77"}
{"BlockIO":"19.2MB / 65.7MB","CPUPerc":"0.83%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.95%","MemUsage":"472.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"76.8MB / 138MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.02MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"71.9kB / 69.8kB","PIDs":"64"}
{"BlockIO":"45.4MB / 159MB","CPUPerc":"0.03%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.43MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"7.96MB / 7.37MB","PIDs":"11"}
```

```text
2027-01-02T01:35:30.311558+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.4MB / 137MB","CPUPerc":"106.11%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.81%","MemUsage":"2.184GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"98.9MB / 107MB","PIDs":"495"}
{"BlockIO":"7.19MB / 200MB","CPUPerc":"0.38%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.40%","MemUsage":"903.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"93MB / 87.8MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.20%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.59MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"34.5kB / 946kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"147kB / 128kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.58%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.44MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"65MB / 6.54MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"207kB / 175kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.06%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"69.6MB / 11.4MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.2MB","CPUPerc":"0.32%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.75MB / 2.55MB","PIDs":"59"}
{"BlockIO":"12.4MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.94%","MemUsage":"74.46MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"21.8MB / 10.9MB","PIDs":"2"}
{"BlockIO":"257MB / 1.2GB","CPUPerc":"0.12%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.29%","MemUsage":"377.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"99.1MB / 29.2MB","PIDs":"76"}
{"BlockIO":"19.3MB / 68.8MB","CPUPerc":"67.08%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"6.89%","MemUsage":"546.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"78.8MB / 142MB","PIDs":"108"}
{"BlockIO":"25.8MB / 1.03MB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"72.5kB / 70.2kB","PIDs":"64"}
{"BlockIO":"45.4MB / 161MB","CPUPerc":"0.02%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.66%","MemUsage":"52.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"8.14MB / 7.52MB","PIDs":"11"}
```

### 2027-01-02T01:35:50.581561+00:00

```sh
npm run test:ui:price
```

```text

> test:ui:price
> node --experimental-vm-modules tests/ui_price_detail.cjs

(node:24823) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: live nightly price, SVG history, weighted zone average/update time and price explanation view

exit_code=0
```

```text
2027-01-02T01:35:51.978987+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.4MB / 137MB","CPUPerc":"109.02%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.53%","MemUsage":"2.176GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.3MB / 110MB","PIDs":"493"}
{"BlockIO":"7.26MB / 200MB","CPUPerc":"0.49%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.24%","MemUsage":"898.4MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"93.5MB / 87.9MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.06%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.59MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"34.9kB / 955kB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"157kB / 137kB","PIDs":"1"}
{"BlockIO":"4.41MB / 7.81MB","CPUPerc":"0.74%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"66.4MB / 6.68MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"213kB / 181kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"1.33%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"71MB / 11.7MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.22MB","CPUPerc":"0.30%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.82MB / 2.6MB","PIDs":"59"}
{"BlockIO":"12.4MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.94%","MemUsage":"74.65MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"24MB / 12.3MB","PIDs":"7"}
{"BlockIO":"257MB / 1.23GB","CPUPerc":"4.19%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.30%","MemUsage":"378MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"101MB / 31.4MB","PIDs":"78"}
{"BlockIO":"19.3MB / 69.9MB","CPUPerc":"1.58%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.96%","MemUsage":"472.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"80.4MB / 145MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.04MB","CPUPerc":"0.02%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"72.9kB / 70.4kB","PIDs":"64"}
{"BlockIO":"45.4MB / 164MB","CPUPerc":"0.46%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.67%","MemUsage":"52.97MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"8.34MB / 7.72MB","PIDs":"11"}
```

### 2027-01-02T01:36:01.639461+00:00

```sh
python3 tests/live_metrics_acceptance.py
```

```text
2027-01-02T01:21:30.287923+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:22:00.333106+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:22:30.383721+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:23:00.419577+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:23:30.486710+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:24:00.575349+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:24:30.649692+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:25:00.696959+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:25:30.777330+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:26:00.846090+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:26:30.880644+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:27:00.917745+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:27:30.955032+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:28:01.003350+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:28:31.045768+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:29:01.097205+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:29:31.133718+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:30:01.169076+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:30:31.206536+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:31:01.238085+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:31:31.282741+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:32:01.318746+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:32:31.357577+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:33:01.399905+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:33:31.433884+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:34:01.469731+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:34:31.507798+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:35:01.543789+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:35:31.584625+00:00 pending= ['Eixample', 'Gràcia', 'Centro', 'Chamberí']
2027-01-02T01:36:01.621302+00:00 pending= []
{"status": "PASS", "segments": [{"portfolio": 1, "zone": "Eixample", "average_15m_eur": 179.21544475468687, "window_ends": ["2027-01-02T01:35:00+00:00", "2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00"], "sample_size": 2507.0}, {"portfolio": 1, "zone": "Gr\u00e0cia", "average_15m_eur": 120.4669090909091, "window_ends": ["2027-01-02T01:35:00+00:00", "2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00"], "sample_size": 495.0}, {"portfolio": 2, "zone": "Centro", "average_15m_eur": 143.5920356037152, "window_ends": ["2027-01-02T01:35:00+00:00", "2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00"], "sample_size": 2584.0}, {"portfolio": 2, "zone": "Chamber\u00ed", "average_15m_eur": 104.78770833333334, "window_ends": ["2027-01-02T01:35:00+00:00", "2027-01-02T01:30:00+00:00", "2027-01-02T01:25:00+00:00"], "sample_size": 576.0}]}

exit_code=0
```

### 2027-01-02T01:36:03.688277+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; print(json.dumps({pm:[{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'average'"'"':s['"'"'average_15m_eur'"'"'],'"'"'end'"'"':s['"'"'average_15m_window_end'"'"']} for s in json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id='"'"'+str(pm)))['"'"'segments'"'"']] for pm in (1,2)}))'
```

```text
{"1": [{"zone": "Eixample", "average": 179.21544475468687, "end": "2027-01-02T01:35:00+00:00"}, {"zone": "Gr\u00e0cia", "average": 120.4669090909091, "end": "2027-01-02T01:35:00+00:00"}], "2": [{"zone": "Centro", "average": 143.5920356037152, "end": "2027-01-02T01:35:00+00:00"}, {"zone": "Chamber\u00ed", "average": 104.78770833333334, "end": "2027-01-02T01:35:00+00:00"}]}

exit_code=0
```

```text
2027-01-02T01:36:13.996766+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"20.4MB / 137MB","CPUPerc":"112.61%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"72.68%","MemUsage":"2.18GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"99.7MB / 114MB","PIDs":"494"}
{"BlockIO":"7.26MB / 200MB","CPUPerc":"0.33%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.27%","MemUsage":"899.1MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"93.6MB / 87.9MB","PIDs":"156"}
{"BlockIO":"0B / 0B","CPUPerc":"0.08%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.46%","MemUsage":"36.59MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"36.1kB / 1MB","PIDs":"2"}
{"BlockIO":"8.19kB / 0B","CPUPerc":"0.00%","Container":"3a92b47a208e77726bc89326e557a6e94effdfd30db9d508d20d9283ff18aa7e","ID":"3a92b47a208e","MemPerc":"0.27%","MemUsage":"21.32MiB / 7.75GiB","Name":"pms-engine-application-simulator-1","NetIO":"171kB / 148kB","PIDs":"1"}
{"BlockIO":"4.42MB / 7.81MB","CPUPerc":"0.73%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"8.52%","MemUsage":"65.43MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"67.6MB / 6.81MB","PIDs":"1"}
{"BlockIO":"3.78MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.59MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"220kB / 187kB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"1.26%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"72.3MB / 11.9MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.24MB","CPUPerc":"0.37%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.51%","MemUsage":"437.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.88MB / 2.64MB","PIDs":"59"}
{"BlockIO":"12.5MB / 0B","CPUPerc":"3.62%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.94%","MemUsage":"74.49MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"24MB / 12.3MB","PIDs":"2"}
{"BlockIO":"257MB / 1.25GB","CPUPerc":"4.65%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.30%","MemUsage":"377.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"103MB / 31.6MB","PIDs":"79"}
{"BlockIO":"19.3MB / 71.1MB","CPUPerc":"2.13%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.96%","MemUsage":"472.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"81.9MB / 147MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.04MB","CPUPerc":"0.03%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"73.5kB / 70.8kB","PIDs":"64"}
{"BlockIO":"45.4MB / 169MB","CPUPerc":"2.18%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.67%","MemUsage":"53.51MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"8.48MB / 7.85MB","PIDs":"11"}
```

### 2027-01-02T01:36:31.609067+00:00

```sh
scripts/demo-compose stop --timeout 15 market-kafka-simulator simulator payment-replay-mirror
```

```text
 Container pms-engine-application-simulator-1 Stopping 
 Container pms-engine-application-payment-replay-mirror-1 Stopping 
 Container pms-engine-application-market-kafka-simulator-1 Stopping 
 Container pms-engine-application-simulator-1 Stopped 
 Container pms-engine-application-market-kafka-simulator-1 Stopped 
 Container pms-engine-application-payment-replay-mirror-1 Stopped 

exit_code=0
```

### 2027-01-02T01:36:33.331049+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-orderly-price 0acb27f8bbec626e3f04af21ec9b8186 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "0acb27f8bbec626e3f04af21ec9b8186" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job 0acb27f8bbec626e3f04af21ec9b8186.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2

exit_code=0
```

### 2027-01-02T01:36:34.848996+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/acceptance-20270102-orderly-market c1d5860a7c844ebe5a38b3b0bd3692d3 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "c1d5860a7c844ebe5a38b3b0bd3692d3" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job c1d5860a7c844ebe5a38b3b0bd3692d3.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b

exit_code=0
```

```text
2027-01-02T01:36:36.095022+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"21.8MB / 140MB","CPUPerc":"1.14%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"44.97%","MemUsage":"1.349GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"100MB / 117MB","PIDs":"77"}
{"BlockIO":"23.4MB / 201MB","CPUPerc":"1.31%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.37%","MemUsage":"902.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"94MB / 88MB","PIDs":"123"}
{"BlockIO":"4.5MB / 7.81MB","CPUPerc":"2.32%","Container":"cc60db7cf617ea134c1d40101dec8c248cf877d74989247fc2609a1dc86a00db","ID":"cc60db7cf617","MemPerc":"13.22%","MemUsage":"101.5MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"68.8MB / 6.93MB","PIDs":"2"}
{"BlockIO":"2.56MB / 0B","CPUPerc":"0.28%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.85%","MemUsage":"35.45MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"73.5MB / 12MB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.02%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"770kB / 1.27MB","CPUPerc":"1.02%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.51%","MemUsage":"437.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"3.94MB / 2.68MB","PIDs":"59"}
{"BlockIO":"12.5MB / 0B","CPUPerc":"0.25%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.94%","MemUsage":"74.49MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"24MB / 12.3MB","PIDs":"2"}
{"BlockIO":"257MB / 1.27GB","CPUPerc":"0.41%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"12.30%","MemUsage":"377.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"105MB / 31.8MB","PIDs":"78"}
{"BlockIO":"19.3MB / 73.2MB","CPUPerc":"1.75%","Container":"f5feea39f309c1bced0d94f6fdb788f586e5f02040e833f84a5ceefc657c3400","ID":"f5feea39f309","MemPerc":"5.96%","MemUsage":"472.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"83.3MB / 150MB","PIDs":"83"}
{"BlockIO":"25.8MB / 1.08MB","CPUPerc":"0.44%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.30%","MemUsage":"103.2MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"74.7kB / 71.1kB","PIDs":"64"}
{"BlockIO":"45.4MB / 173MB","CPUPerc":"0.48%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.69%","MemUsage":"55.15MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"8.61MB / 7.96MB","PIDs":"12"}
```

### 2027-01-02T01:36:36.706256+00:00

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

```text
{"status": "PASS", "kafka_end": 250270, "bronze_next_offset": 250270, "decision_id": "ff7207bf-35a1-4a91-a8ba-e13789cc7cdb", "ui_projection_rows": 1, "dynamodb_matches": true, "s3_object": "warehouse/bronze/price-decisions/ingest_date=2027-01-02/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=250206_offset_end_exclusive=250270.jsonl.gz"}

exit_code=0
```

### 2027-01-02T01:37:24.790610+00:00

```sh
docker stop --timeout 30 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-lakehouse-consumer-1

exit_code=0
```

### 2027-01-02T01:37:55.486771+00:00

```sh
scripts/demo-compose stop --timeout 30 price-history-projector api kafka-connect flink-taskmanager flink-jobmanager
```

```text
 Container pms-engine-application-flink-taskmanager-1 Stopping 
 Container pms-engine-application-price-history-projector-1 Stopping 
 Container pms-engine-application-kafka-connect-1 Stopping 
 Container pms-engine-application-flink-taskmanager-1 Stopped 
 Container pms-engine-application-flink-jobmanager-1 Stopping 
 Container pms-engine-application-flink-jobmanager-1 Stopped 
 Container pms-engine-application-kafka-connect-1 Stopped 
 Container pms-engine-application-price-history-projector-1 Stopped 
 Container pms-engine-application-api-1 Stopping 
 Container pms-engine-application-api-1 Stopped 

exit_code=0
```

### 2027-01-02T01:37:56.310313+00:00

```sh
scripts/demo-compose stop --timeout 60 kafka
```

```text
 Container pms-engine-application-kafka-1 Stopping 
 Container pms-engine-application-kafka-1 Stopped 

exit_code=0
```

### 2027-01-02T01:37:57.233643+00:00

```sh
scripts/demo-compose stop --timeout 30 zookeeper postgres localstack
```

```text
 Container pms-engine-application-zookeeper-1 Stopping 
 Container pms-engine-application-localstack-1 Stopping 
 Container pms-engine-application-postgres-1 Stopping 
 Container pms-engine-application-postgres-1 Stopped 
 Container pms-engine-application-zookeeper-1 Stopped 
 Container pms-engine-application-localstack-1 Stopped 

exit_code=0
```

### 2027-01-02T01:37:57.284991+00:00

```sh
docker ps --filter label=com.docker.compose.project=pms-engine-application --format '{{.Names}} {{.Status}}'
```

```text

exit_code=0
```

### 2027-01-02T01:38:04.561874+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 160 postgres zookeeper localstack
```

```text
time="2027-01-02T02:37:57+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-postgres-1 Starting 
 Container pms-engine-application-zookeeper-1 Starting 
 Container pms-engine-application-localstack-1 Starting 
 Container pms-engine-application-localstack-1 Started 
 Container pms-engine-application-zookeeper-1 Started 
 Container pms-engine-application-postgres-1 Started 
 Container pms-engine-application-zookeeper-1 Waiting 
 Container pms-engine-application-localstack-1 Waiting 
 Container pms-engine-application-postgres-1 Waiting 
 Container pms-engine-application-zookeeper-1 Healthy 
 Container pms-engine-application-postgres-1 Healthy 
 Container pms-engine-application-localstack-1 Healthy 

exit_code=0
```

### 2027-01-02T01:38:10.934274+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 160 kafka
```

```text
time="2027-01-02T02:38:04+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-1 Recreate 
 Container pms-engine-application-kafka-1 Recreated 
 Container pms-engine-application-kafka-1 Starting 
 Container pms-engine-application-kafka-1 Started 
 Container pms-engine-application-kafka-1 Waiting 
 Container pms-engine-application-kafka-1 Healthy 

exit_code=0
```

### 2027-01-02T01:38:33.891440+00:00

```sh
scripts/demo-compose up -d --no-deps --wait --wait-timeout 120 api flink-jobmanager
```

```text
time="2027-01-02T02:38:23+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-jobmanager-1 Starting 
 Container pms-engine-application-api-1 Starting 
 Container pms-engine-application-flink-jobmanager-1 Started 
 Container pms-engine-application-api-1 Started 
 Container pms-engine-application-api-1 Waiting 
 Container pms-engine-application-flink-jobmanager-1 Waiting 
 Container pms-engine-application-api-1 Healthy 
 Container pms-engine-application-flink-jobmanager-1 Healthy 

exit_code=0
```

### 2027-01-02T01:38:34.174385+00:00

```sh
scripts/demo-compose up -d --no-deps flink-taskmanager kafka-connect
```

```text
time="2027-01-02T02:38:34+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-kafka-connect-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-kafka-connect-1 Started 
 Container pms-engine-application-flink-taskmanager-1 Started 

exit_code=0
```

### 2027-01-02T01:38:44.463039+00:00

```sh
scripts/demo-compose run --rm --no-deps -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2 -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b flink-submit
```

```text
time="2027-01-02T02:38:34+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-submit-run-9bbb63fdb2d3 Creating 
 Container pms-engine-application-flink-submit-run-9bbb63fdb2d3 Created 
Restoring pms-price-engine from file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "flink_job_starting", "timestamp": "2027-01-02T01:38:39.220651Z", "level": "info"}
Job has been submitted with JobID 39fafca2d3b77ecc019fa22af7bbecc4
Restoring market-pulse-job from file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
crcmod package not found. This package is required if python-snappy or google-crc32c are not installed. To ensure crcmod is installed, install the tfrecord extra: pip install apache-beam[tfrecord]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "market_pulse_job_starting", "timestamp": "2027-01-02T01:38:43.407747Z", "level": "info"}
Job has been submitted with JobID 27459dbf929a0b947f43ab40f336ba45

exit_code=0
```

### 2027-01-02T01:38:44.775338+00:00

```sh
scripts/demo-compose up -d --no-deps payment-replay-mirror price-history-projector
```

```text
time="2027-01-02T02:38:44+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-price-history-projector-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Starting 
 Container pms-engine-application-payment-replay-mirror-1 Started 
 Container pms-engine-application-price-history-projector-1 Started 

exit_code=0
```

### 2027-01-02T01:38:47.326485+00:00

```sh
python3 scripts/start_aws_history.py --profile personal --bucket pms-demo-history-20261228105830889900000001 --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build --consumer-name pms-price-history-bronze-v1 --batch-size 1500
```

```text
time="2027-01-02T02:38:45+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-run-fa1ef620aa80 Creating 
 Container pms-engine-application-lakehouse-consumer-run-fa1ef620aa80 Created 
2027-01-02 01:38:45,916 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:38:45,917 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.5', 29092)]>: Broker version identified as 2.6
2027-01-02 01:38:45,917 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:38:45,919 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.5', 29092)]>: connecting to kafka:29092 [('172.19.0.5', 29092) IPv4]
2027-01-02 01:38:45,919 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Connection complete.
2027-01-02 01:38:45,919 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
2027-01-02 01:38:46,026 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.5', 29092)]>: Closing connection. 
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=250270
Starting history consumer with temporary credentials expiring at 2027-01-02T02:38:46+00:00
time="2027-01-02T02:38:47+01:00" level=warning msg="Found orphan containers (pms-engine-application-payment-replay-mirror-1, pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-1 Recreate 
 Container pms-engine-application-lakehouse-consumer-1 Recreated 
 Container pms-engine-application-lakehouse-consumer-1 Starting 
 Container pms-engine-application-lakehouse-consumer-1 Started 

exit_code=0
```

```text
2027-01-02T01:39:05.648996+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"0B / 7.73MB","CPUPerc":"0.22%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"7.65%","MemUsage":"58.72MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"13.5kB / 7.97kB","PIDs":"1"}
{"BlockIO":"12.7MB / 1.27MB","CPUPerc":"6.30%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.06%","MemUsage":"401.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"228kB / 443kB","PIDs":"83"}
{"BlockIO":"10MB / 127MB","CPUPerc":"8.66%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"56.64%","MemUsage":"1.699GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"86.7MB / 813kB","PIDs":"329"}
{"BlockIO":"26.7MB / 196MB","CPUPerc":"8.81%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.57%","MemUsage":"846.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.7MB / 86.7MB","PIDs":"158"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.21%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.41MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"10.2kB / 7.68kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.25%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.42%","MemUsage":"34.37MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"10.8kB / 9.45kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.02%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 233kB","CPUPerc":"2.68%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.22%","MemUsage":"414.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"465kB / 122kB","PIDs":"67"}
{"BlockIO":"4.03MB / 0B","CPUPerc":"0.22%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.56%","MemUsage":"44.53MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"17.6kB / 12.6kB","PIDs":"2"}
{"BlockIO":"154MB / 1.86MB","CPUPerc":"0.69%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"9.51%","MemUsage":"292MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"10.2kB / 3.97kB","PIDs":"63"}
{"BlockIO":"8.86MB / 283kB","CPUPerc":"0.16%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.3MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"33.2kB / 44.4kB","PIDs":"64"}
{"BlockIO":"3.35MB / 258kB","CPUPerc":"2.85%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.39%","MemUsage":"30.6MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"97.4kB / 238kB","PIDs":"11"}
```

### 2027-01-02T01:39:07.462992+00:00

```sh
scripts/demo-compose up -d --no-deps market-kafka-simulator
```

```text
time="2027-01-02T02:39:07+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-market-kafka-simulator-1 Starting 
 Container pms-engine-application-market-kafka-simulator-1 Started 

exit_code=0
```

### 2027-01-02T01:39:07.623957+00:00

```sh
docker exec pms-engine-application-kafka-connect-1 curl -fsS localhost:8083/connectors/pms-connector/status
```

```text
{"name":"pms-connector","connector":{"state":"RUNNING","worker_id":"172.19.0.8:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"172.19.0.8:8083"}],"type":"source"}
exit_code=0
```

### 2027-01-02T01:39:07.709363+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"27459dbf929a0b947f43ab40f336ba45","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798853923912,"end-time":-1,"duration":23790,"state":"RUNNING","last-modification":1798853926621,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"39fafca2d3b77ecc019fa22af7bbecc4","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798853919845,"end-time":-1,"duration":27857,"state":"RUNNING","last-modification":1798853923216,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0}]}
exit_code=0
```

### 2027-01-02T01:39:07.784723+00:00

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo rss,args --sort=-rss | head -2; cat /sys/fs/cgroup/memory.events'
```

```text
  RSS COMMAND
1298928 /opt/java/openjdk/bin/java -Xmx536870912 -Xms536870912 -XX:MaxDirectMemorySize=234881024 -XX:MaxMetaspaceSize=268435456 -XX:+IgnoreUnrecognizedVMOptions --add-exports=java.rmi/sun.rmi.registry=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.tree=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED -Djava.security.manager=allow -Dlog.file=/opt/flink/log/flink--taskexecutor-1-6dd47d467897.log -Dlog4j.configuration=file:/opt/flink/conf/log4j-console.properties -Dlog4j.configurationFile=file:/opt/flink/conf/log4j-console.properties -Dlogback.configurationFile=file:/opt/flink/conf/logback-console.xml -classpath /opt/flink/lib/flink-cep-2.3.0.jar:/opt/flink/lib/flink-connector-files-2.3.0.jar:/opt/flink/lib/flink-csv-2.3.0.jar:/opt/flink/lib/flink-json-2.3.0.jar:/opt/flink/lib/flink-scala_2.12-2.3.0.jar:/opt/flink/lib/flink-sql-connector-kafka.jar:/opt/flink/lib/flink-table-api-java-uber-2.3.0.jar:/opt/flink/lib/flink-table-planner-loader-2.3.0.jar:/opt/flink/lib/flink-table-runtime-2.3.0.jar:/opt/flink/lib/log4j-1.2-api-2.25.3.jar:/opt/flink/lib/log4j-api-2.25.3.jar:/opt/flink/lib/log4j-core-2.25.3.jar:/opt/flink/lib/log4j-layout-template-json-2.25.3.jar:/opt/flink/lib/log4j-slf4j-impl-2.25.3.jar:/opt/flink/lib/flink-dist-2.3.0.jar:::: org.apache.flink.runtime.taskexecutor.TaskManagerRunner --configDir /opt/flink/conf -D taskmanager.memory.network.min=100663296b -D taskmanager.cpu.cores=2.0 -D taskmanager.memory.task.off-heap.size=0b -D taskmanager.memory.jvm-metaspace.size=268435456b -D external-resources=none -D taskmanager.memory.jvm-overhead.min=234881024b -D taskmanager.memory.framework.off-heap.size=134217728b -D taskmanager.memory.network.max=100663296b -D taskmanager.memory.framework.heap.size=134217728b -D taskmanager.memory.managed.size=536870912b -D taskmanager.memory.task.heap.size=402653184b -D taskmanager.numberOfTaskSlots=2 -D taskmanager.memory.jvm-overhead.max=234881024b
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0

exit_code=0
```

### 2027-01-02T01:39:17.536544+00:00

```sh
python3 tests/pricing_today.py
```

```text
OK: today (2027-01-02) has current prices for all 30 demo apartments

exit_code=0
```

### 2027-01-02T01:39:19.572702+00:00

```sh
npm run test:ui:today
```

```text

> test:ui:today
> node --experimental-vm-modules tests/ui_today.cjs

(node:25107) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: today prices or agreed booking rates rendered for all 30 apartments in both portfolios

exit_code=0
```

### 2027-01-02T01:39:20.904284+00:00

```sh
npm run test:ui:price
```

```text

> test:ui:price
> node --experimental-vm-modules tests/ui_price_detail.cjs

(node:25122) ExperimentalWarning: VM Modules is an experimental feature and might change at any time
(Use `node --trace-warnings ...` to show where the warning was created)
PASS: live nightly price, SVG history, weighted zone average/update time and price explanation view

exit_code=0
```

```text
2027-01-02T01:39:27.749370+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"0B / 7.73MB","CPUPerc":"0.00%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"7.86%","MemUsage":"60.36MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"1.15MB / 96.5kB","PIDs":"1"}
{"BlockIO":"12.7MB / 1.44MB","CPUPerc":"14.47%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.29%","MemUsage":"419.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"1.72MB / 3.06MB","PIDs":"83"}
{"BlockIO":"12.1MB / 127MB","CPUPerc":"12.90%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"67.88%","MemUsage":"2.036GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.1MB / 3.78MB","PIDs":"397"}
{"BlockIO":"26.7MB / 196MB","CPUPerc":"1.42%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"27.42%","MemUsage":"842.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"86.8MB / 86.7MB","PIDs":"158"}
{"BlockIO":"15.1MB / 0B","CPUPerc":"0.20%","Container":"bf53321b5f2ea5ef359add9e02f0328d2ca28f514fbcd82b007585d6db0c9cea","ID":"bf53321b5f2e","MemPerc":"0.49%","MemUsage":"39.1MiB / 7.75GiB","Name":"pms-engine-application-market-kafka-simulator-1","NetIO":"9.68kB / 48.5kB","PIDs":"2"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.15%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.42MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"17.3kB / 13.4kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"5.19%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.49%","MemUsage":"34.52MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"1.31MB / 212kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 250kB","CPUPerc":"1.73%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.26%","MemUsage":"417.7MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"524kB / 166kB","PIDs":"69"}
{"BlockIO":"4.04MB / 0B","CPUPerc":"0.22%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.81%","MemUsage":"64.34MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"5.29MB / 1.63MB","PIDs":"7"}
{"BlockIO":"154MB / 23MB","CPUPerc":"12.25%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.49%","MemUsage":"322.3MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"2.24MB / 5.22MB","PIDs":"66"}
{"BlockIO":"8.86MB / 295kB","CPUPerc":"0.20%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.3MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"34.1kB / 44.8kB","PIDs":"64"}
{"BlockIO":"4.09MB / 3.35MB","CPUPerc":"0.59%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.43%","MemUsage":"34MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"337kB / 521kB","PIDs":"11"}
```

### 2027-01-02T01:39:36.205119+00:00

```sh
scripts/demo-compose stop --timeout 15 market-kafka-simulator simulator
```

```text
 Container pms-engine-application-simulator-1 Stopping 
 Container pms-engine-application-market-kafka-simulator-1 Stopping 
 Container pms-engine-application-simulator-1 Stopped 
 Container pms-engine-application-market-kafka-simulator-1 Stopped 

exit_code=0
```

### 2027-01-02T01:39:41.073296+00:00

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

```text
{"status": "PASS", "kafka_end": 250578, "bronze_next_offset": 250582, "decision_id": "2ba03e7a-6556-49fb-a25b-4f1e9b103443", "ui_projection_rows": 1, "dynamodb_matches": true, "s3_object": "warehouse/bronze/price-decisions/ingest_date=2027-01-02/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=250518_offset_end_exclusive=250582.jsonl.gz"}

exit_code=0
```

### 2027-01-02T01:39:41.920439+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-ui-price-history-v1
```

```text

GROUP                   TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                              HOST            CLIENT-ID
pms-ui-price-history-v1 price-decision-events.v1 0          250582          250582          0               kafka-python-2.2.15-4cb9bff6-812a-4332-a504-d88cab6746ff /172.19.0.11    kafka-python-2.2.15

exit_code=0
```

### 2027-01-02T01:39:44.044086+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.05GiB / 3GiB 68.33% 31.04%
pms-engine-application-lakehouse-consumer-1 60.79MiB / 768MiB 7.92% 0.09%

exit_code=0
```

### 2027-01-02T01:39:44.224205+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
market-pulse-job {"completed": {"className": "completed", "id": 418, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798853926621, "latest_ack_timestamp": 1798853926659, "checkpointed_size": 134242, "state_size": 134242, "end_to_end_duration": 38, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/27459dbf929a0b947f43ab40f336ba45/chk-418", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 417, "restore_timestamp": 1798853923939, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-orderly-market/savepoint-c1d586-790ca46ef54b"}}
Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows, Map -> Sink: Unnamed {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
pms-price-engine {"completed": {"className": "completed", "id": 401, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798853983219, "latest_ack_timestamp": 1798853983274, "checkpointed_size": 212931, "state_size": 730538, "end_to_end_duration": 55, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/39fafca2d3b77ecc019fa22af7bbecc4/chk-401", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 399, "restore_timestamp": 1798853920029, "is_savepoint": true, "external_path": "file:/checkpoints/acceptance-20270102-orderly-price/savepoint-0acb27-0a8439454ba2"}}
Source: market-price-bridge -> Map, _stream_key_by_map_operator {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator) {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed {'read-bytes': 0, 'read-bytes-complete': False, 'write-bytes': 0, 'write-bytes-complete': False, 'read-records': 0, 'read-records-complete': False, 'write-records': 0, 'write-records-complete': False, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 0, 'accumulated-busy-time': 0.0}
taskmanagers {"taskmanagers": [{"id": "172.19.0.9:37563-d884cc", "path": "pekko.tcp://flink@172.19.0.9:37563/user/rpc/taskmanager_0", "dataPort": 37057, "jmxPort": -1, "timeSinceLastHeartbeat": 1798853975449, "slotsNumber": 2, "freeSlots": 0, "assignedTasks": 24, "totalResource": {"cpuCores": 2.0, "taskHeapMemory": 384, "taskOffHeapMemory": 0, "managedMemory": 512, "networkMemory": 96, "extendedResources": {}}, "freeResource": {"cpuCores": 0.0, "taskHeapMemory": 0, "taskOffHeapMemory": 0, "managedMemory": 0, "networkMemory": 0, "extendedResources": {}}, "hardware": {"cpuCores": 10, "physicalMemory": 3221225472, "freeMemory": 536870912, "managedMemory": 536870912}, "memoryConfiguration": {"frameworkHeap": 134217728, "taskHeap": 402653184, "frameworkOffHeap": 134217728, "taskOffHeap": 0, "networkMemory": 100663296, "managedMemory": 536870912, "jvmMetaspace": 268435456, "jvmOverhead": 234881024, "totalFlinkMemory": 1308622848, "totalProcessMemory": 1811939328}}]}

exit_code=0
```

### 2027-01-02T01:39:44.279047+00:00

```sh
git status --short
```

```text
 M compose.cdc.yml
 M compose.engine.yml
 M compose.flink-memory-experiment.yml
 M compose.price-history.yml
 M docs/adr/0003-kafka-history-backpressure-and-scaling.md
 M docs/architecture/current-deployment.md
 M docs/architecture/rms-ui-checklist.md
 M docs/runbooks/flink-memory-experiment.md
 M docs/runbooks/local.md
 M docs/runbooks/price-pipeline-preflight.md
 M infra/flink/Dockerfile
 M package.json
 M tests/price_breakdown.cjs
 M tests/ui_today.cjs
?? docs/reports/2027-01-02-first-cut-acceptance.md
?? docs/runbooks/on-demand-demo.md
?? infra/flink/patch_market_window_weights.py
?? scripts/demo-compose
?? scripts/monitor_demo_resources.py
?? tests/check_market_window_weights.py
?? tests/live_history_acceptance.py
?? tests/live_metrics_acceptance.py
?? tests/live_override_acceptance.py
?? tests/live_reservation_acceptance.py
?? tests/live_rule_acceptance.py
?? tests/ui_acceptance.cjs
?? tests/ui_price_detail.cjs
?? tests/ui_session.cjs

exit_code=0
```

```text
2027-01-02T01:39:49.862450+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"94.2kB / 7.73MB","CPUPerc":"0.26%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"7.92%","MemUsage":"60.79MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2MB / 195kB","PIDs":"1"}
{"BlockIO":"17MB / 1.62MB","CPUPerc":"12.50%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.60%","MemUsage":"444.4MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"2.55MB / 4.6MB","PIDs":"99"}
{"BlockIO":"12.2MB / 128MB","CPUPerc":"5.79%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"68.51%","MemUsage":"2.055GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.4MB / 6.49MB","PIDs":"397"}
{"BlockIO":"27MB / 196MB","CPUPerc":"2.93%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.09%","MemUsage":"862.9MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.6MB / 86.8MB","PIDs":"162"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.27%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"23.8kB / 18.9kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.28%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.50%","MemUsage":"34.57MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"2.02MB / 334kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 283kB","CPUPerc":"1.54%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"569kB / 201kB","PIDs":"68"}
{"BlockIO":"4.04MB / 0B","CPUPerc":"5.38%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.81%","MemUsage":"64.16MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"5.3MB / 1.64MB","PIDs":"2"}
{"BlockIO":"154MB / 35.3MB","CPUPerc":"0.26%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.50%","MemUsage":"322.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"3.21MB / 5.32MB","PIDs":"66"}
{"BlockIO":"8.86MB / 319kB","CPUPerc":"0.18%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.3MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"34.6kB / 45kB","PIDs":"64"}
{"BlockIO":"4.25MB / 5.01MB","CPUPerc":"0.29%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.44%","MemUsage":"34.7MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"421kB / 592kB","PIDs":"11"}
```

```text
2027-01-02T01:40:11.042391+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"94.2kB / 7.73MB","CPUPerc":"0.20%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"7.92%","MemUsage":"60.79MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2MB / 201kB","PIDs":"1"}
{"BlockIO":"17MB / 1.81MB","CPUPerc":"2.35%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.37%","MemUsage":"425.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"2.66MB / 4.72MB","PIDs":"83"}
{"BlockIO":"12.2MB / 128MB","CPUPerc":"5.42%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"68.33%","MemUsage":"2.05GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.5MB / 6.66MB","PIDs":"395"}
{"BlockIO":"27MB / 196MB","CPUPerc":"1.88%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.10%","MemUsage":"863.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.7MB / 86.8MB","PIDs":"162"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.18%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.43MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"30.6kB / 24.7kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.16%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.51%","MemUsage":"34.57MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"2.02MB / 341kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 315kB","CPUPerc":"1.19%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.27%","MemUsage":"418.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"590kB / 220kB","PIDs":"67"}
{"BlockIO":"4.04MB / 0B","CPUPerc":"4.28%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.81%","MemUsage":"64.16MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"5.3MB / 1.64MB","PIDs":"2"}
{"BlockIO":"154MB / 35.4MB","CPUPerc":"0.32%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.50%","MemUsage":"322.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"3.21MB / 5.32MB","PIDs":"66"}
{"BlockIO":"8.86MB / 340kB","CPUPerc":"0.14%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.3MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"35.2kB / 45.4kB","PIDs":"64"}
{"BlockIO":"4.25MB / 5.01MB","CPUPerc":"0.20%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.44%","MemUsage":"34.7MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"426kB / 598kB","PIDs":"11"}
```

```text
2027-01-02T01:40:33.052225+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"94.2kB / 7.73MB","CPUPerc":"0.20%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"7.92%","MemUsage":"60.8MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2.01MB / 207kB","PIDs":"1"}
{"BlockIO":"17.1MB / 2.01MB","CPUPerc":"10.48%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.41%","MemUsage":"429.6MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"2.81MB / 4.92MB","PIDs":"83"}
{"BlockIO":"12.7MB / 128MB","CPUPerc":"9.20%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"68.93%","MemUsage":"2.068GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.7MB / 6.81MB","PIDs":"407"}
{"BlockIO":"27MB / 196MB","CPUPerc":"1.37%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.11%","MemUsage":"863.6MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"87.7MB / 86.8MB","PIDs":"162"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.09%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.44MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"37.4kB / 30.5kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.31%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.51%","MemUsage":"34.58MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"2.03MB / 349kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 356kB","CPUPerc":"1.35%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.28%","MemUsage":"418.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"614kB / 244kB","PIDs":"67"}
{"BlockIO":"4.04MB / 0B","CPUPerc":"2.22%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.81%","MemUsage":"64.17MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"5.69MB / 1.95MB","PIDs":"2"}
{"BlockIO":"154MB / 35.4MB","CPUPerc":"5.51%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.53%","MemUsage":"323.4MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"3.28MB / 5.67MB","PIDs":"66"}
{"BlockIO":"8.86MB / 377kB","CPUPerc":"0.18%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.31MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"35.7kB / 45.6kB","PIDs":"64"}
{"BlockIO":"4.25MB / 5.05MB","CPUPerc":"0.48%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.44%","MemUsage":"35.2MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"449kB / 630kB","PIDs":"11"}
```

```text
2027-01-02T01:40:55.155990+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"94.2kB / 7.73MB","CPUPerc":"0.12%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.06%","MemUsage":"61.94MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"2.76MB / 279kB","PIDs":"1"}
{"BlockIO":"17.1MB / 2.16MB","CPUPerc":"42.95%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.40%","MemUsage":"428.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"3.73MB / 6.55MB","PIDs":"83"}
{"BlockIO":"12.7MB / 128MB","CPUPerc":"3.64%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"68.96%","MemUsage":"2.069GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"87.9MB / 9.11MB","PIDs":"407"}
{"BlockIO":"27MB / 197MB","CPUPerc":"1.03%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.36%","MemUsage":"871.4MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.1MB / 86.9MB","PIDs":"160"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.20%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.45MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"44.3kB / 36.2kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"4.97%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"2.82MB / 475kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 373kB","CPUPerc":"0.89%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.42%","MemUsage":"430.2MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"662kB / 280kB","PIDs":"66"}
{"BlockIO":"4.04MB / 0B","CPUPerc":"3.03%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.32MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"7.66MB / 3.54MB","PIDs":"3"}
{"BlockIO":"154MB / 48.2MB","CPUPerc":"17.58%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"10.81%","MemUsage":"332.1MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"4.69MB / 7.52MB","PIDs":"66"}
{"BlockIO":"8.86MB / 389kB","CPUPerc":"0.09%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.75MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"36.4kB / 46kB","PIDs":"64"}
{"BlockIO":"4.37MB / 6.6MB","CPUPerc":"3.53%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.45%","MemUsage":"35.91MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"591kB / 806kB","PIDs":"11"}
```

### 2027-01-02T01:40:58.016188+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T01:40:58.166218+00:00

```sh
docker exec pms-engine-application-api-1 python -c 'import json,urllib.request; print(json.dumps({pm:[{'"'"'zone'"'"':s['"'"'neighborhood'"'"'],'"'"'average'"'"':s['"'"'average_15m_eur'"'"'],'"'"'end'"'"':s['"'"'average_15m_window_end'"'"']} for s in json.load(urllib.request.urlopen('"'"'http://localhost:8000/api/market-pulse?property_manager_id='"'"'+str(pm)))['"'"'segments'"'"']] for pm in (1,2)}))'
```

```text
{"1": [{"zone": "Eixample", "average": 179.21544475468687, "end": "2027-01-02T01:35:00+00:00"}, {"zone": "Gr\u00e0cia", "average": 120.4669090909091, "end": "2027-01-02T01:35:00+00:00"}], "2": [{"zone": "Centro", "average": 143.5920356037152, "end": "2027-01-02T01:35:00+00:00"}, {"zone": "Chamber\u00ed", "average": 104.78770833333334, "end": "2027-01-02T01:35:00+00:00"}]}

exit_code=0
```

```text
2027-01-02T01:41:17.297321+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.02MB / 7.73MB","CPUPerc":"0.06%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.07%","MemUsage":"61.97MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"3.5MB / 318kB","PIDs":"1"}
{"BlockIO":"17.1MB / 2.38MB","CPUPerc":"0.91%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.46%","MemUsage":"433.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"4.7MB / 8.27MB","PIDs":"83"}
{"BlockIO":"12.7MB / 128MB","CPUPerc":"105.37%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"69.26%","MemUsage":"2.078GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.2MB / 11.1MB","PIDs":"464"}
{"BlockIO":"27MB / 197MB","CPUPerc":"0.35%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.39%","MemUsage":"872.3MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.2MB / 86.9MB","PIDs":"160"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.52MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"52.9kB / 43.9kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.31%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"3.62MB / 602kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 422kB","CPUPerc":"0.44%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.45%","MemUsage":"432.8MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"709kB / 317kB","PIDs":"66"}
{"BlockIO":"4.1MB / 0B","CPUPerc":"1.99%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.31MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"9.19MB / 4.76MB","PIDs":"2"}
{"BlockIO":"154MB / 62MB","CPUPerc":"4.36%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.01%","MemUsage":"338.2MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"6.1MB / 9.13MB","PIDs":"66"}
{"BlockIO":"8.86MB / 410kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.75MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"37.1kB / 46.3kB","PIDs":"64"}
{"BlockIO":"4.43MB / 8.08MB","CPUPerc":"0.38%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.46%","MemUsage":"36.61MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"724kB / 965kB","PIDs":"11"}
```

### 2027-01-02T01:41:28.913664+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.088GiB / 3GiB 69.60% 120.92%
pms-engine-application-lakehouse-consumer-1 62.01MiB / 768MiB 8.07% 4.30%

exit_code=0
```

### 2027-01-02T01:41:29.003761+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms-price-history-bronze-v1|250853

exit_code=0
```

### 2027-01-02T01:41:31.648421+00:00

```sh
python3 tests/live_rule_acceptance.py
```

```text
COMMAND: UPDATE pms.payment_lines SET updated_at=now() WHERE apartment_id=APT-001
UPDATE 1
COMMAND: UPDATE pms.payment_lines SET updated_at=now() WHERE apartment_id=APT-001
UPDATE 1
{"new_version": 8, "restored_parameters_version": 9, "restored_price_visible": true, "stale_version_withheld": true, "strategy_recalculated_after_explicit_cost_refresh": true, "strategy_recalculated_without_cost_event": false}
ACCEPTANCE GAP: strategy alone plus a market event did not recalculate; explicit cost refresh was required

exit_code=1
```

```text
2027-01-02T01:41:39.364769+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.02MB / 7.73MB","CPUPerc":"0.06%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.19%","MemUsage":"62.92MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.62MB / 465kB","PIDs":"1"}
{"BlockIO":"17.1MB / 3.51MB","CPUPerc":"0.80%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.48%","MemUsage":"435.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"6.06MB / 10.7MB","PIDs":"83"}
{"BlockIO":"12.7MB / 128MB","CPUPerc":"105.84%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"69.61%","MemUsage":"2.088GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.6MB / 14MB","PIDs":"461"}
{"BlockIO":"27MB / 197MB","CPUPerc":"0.33%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.51%","MemUsage":"875.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.3MB / 86.9MB","PIDs":"159"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.53MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"61kB / 51kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.11%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"4.79MB / 788kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 446kB","CPUPerc":"0.36%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.45%","MemUsage":"432.9MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"768kB / 363kB","PIDs":"65"}
{"BlockIO":"4.1MB / 0B","CPUPerc":"0.05%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.34MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.2MB / 5.61MB","PIDs":"2"}
{"BlockIO":"154MB / 81.5MB","CPUPerc":"0.11%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.02%","MemUsage":"338.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"7.91MB / 10.2MB","PIDs":"65"}
{"BlockIO":"8.86MB / 430kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.76MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"37.7kB / 46.6kB","PIDs":"64"}
{"BlockIO":"4.54MB / 10.3MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.47%","MemUsage":"37.46MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"879kB / 1.13MB","PIDs":"11"}
```

### 2027-01-02T01:41:45.813490+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select apartment_id,version,target_margin,competitiveness_discount from pms.pricing_strategies where apartment_id='"'"'APT-001'"'"' order by version desc limit 1; select application_name,state from pg_stat_replication;'
```

```text
APT-001|9|0.2500|0.0400
Debezium Streaming|streaming

exit_code=0
```

```text
2027-01-02T01:42:01.069242+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.02MB / 7.73MB","CPUPerc":"0.08%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.19%","MemUsage":"62.92MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.63MB / 471kB","PIDs":"1"}
{"BlockIO":"17.1MB / 4.59MB","CPUPerc":"0.80%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.50%","MemUsage":"436.1MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"6.17MB / 10.8MB","PIDs":"83"}
{"BlockIO":"12.8MB / 129MB","CPUPerc":"107.72%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"69.80%","MemUsage":"2.094GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.8MB / 14.5MB","PIDs":"461"}
{"BlockIO":"27MB / 197MB","CPUPerc":"0.75%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.69%","MemUsage":"881.2MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.7MB / 87MB","PIDs":"159"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.06%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"67.7kB / 56.8kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"1.19%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"4.8MB / 796kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 463kB","CPUPerc":"0.54%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"791kB / 384kB","PIDs":"65"}
{"BlockIO":"4.1MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.32MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.2MB / 5.62MB","PIDs":"2"}
{"BlockIO":"154MB / 81.6MB","CPUPerc":"0.19%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.02%","MemUsage":"338.6MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"7.91MB / 10.2MB","PIDs":"65"}
{"BlockIO":"8.86MB / 442kB","CPUPerc":"0.06%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.76MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"38.3kB / 46.9kB","PIDs":"64"}
{"BlockIO":"4.6MB / 10.3MB","CPUPerc":"0.00%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.47%","MemUsage":"37.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"884kB / 1.13MB","PIDs":"11"}
```

### 2027-01-02T01:42:06.674190+00:00

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

```text
{"status": "PASS", "kafka_end": 251004, "bronze_next_offset": 251004, "decision_id": "d89f39e8-5761-410f-a6a0-9981911ead97", "ui_projection_rows": 1, "dynamodb_matches": true, "s3_object": "warehouse/bronze/price-decisions/ingest_date=2027-01-02/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=250853_offset_end_exclusive=251004.jsonl.gz"}

exit_code=0
```

### 2027-01-02T01:42:06.972092+00:00

```sh
python3 tests/pricing_today.py
```

```text
OK: today (2027-01-02) has current prices for all 30 demo apartments

exit_code=0
```

### 2027-01-02T01:42:07.800376+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group pms-ui-price-history-v1
```

```text

GROUP                   TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                              HOST            CLIENT-ID
pms-ui-price-history-v1 price-decision-events.v1 0          251004          251004          0               kafka-python-2.2.15-4cb9bff6-812a-4332-a504-d88cab6746ff /172.19.0.11    kafka-python-2.2.15

exit_code=0
```

### 2027-01-02T01:42:08.618601+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:251004

exit_code=0
```

### 2027-01-02T01:42:08.727600+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"';'
```

```text
pms-price-history-bronze-v1|251004

exit_code=0
```

### 2027-01-02T01:42:08.785137+00:00

```sh
docker ps --format '{{.Names}} {{.Status}}'
```

```text
pms-engine-application-lakehouse-consumer-1 Up 3 minutes
pms-engine-application-kafka-1 Up 4 minutes (healthy)
pms-engine-application-flink-taskmanager-1 Up 3 minutes
pms-engine-application-flink-jobmanager-1 Up 3 minutes (healthy)
pms-engine-application-payment-replay-mirror-1 Up 3 minutes
pms-engine-application-price-history-projector-1 Up 3 minutes
spoki-data-viewer Up 15 hours
pms-engine-application-kafka-connect-1 Up 3 minutes
pms-engine-application-api-1 Up 3 minutes (healthy)
pms-engine-application-localstack-1 Up 4 minutes (healthy)
pms-engine-application-zookeeper-1 Up 4 minutes
pms-engine-application-postgres-1 Up 4 minutes (healthy)

exit_code=0
```

```text
2027-01-02T01:42:23.090101+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.11MB / 7.73MB","CPUPerc":"0.07%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.19%","MemUsage":"62.91MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.77MB / 488kB","PIDs":"1"}
{"BlockIO":"17.6MB / 4.82MB","CPUPerc":"2.74%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"5.50%","MemUsage":"436.3MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"6.28MB / 11MB","PIDs":"83"}
{"BlockIO":"12.8MB / 129MB","CPUPerc":"107.26%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"69.43%","MemUsage":"2.083GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"88.8MB / 14.6MB","PIDs":"459"}
{"BlockIO":"27MB / 197MB","CPUPerc":"0.35%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"28.80%","MemUsage":"884.7MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"88.8MB / 87MB","PIDs":"159"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.11%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.54MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"74.5kB / 62.5kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.08%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"4.8MB / 803kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.01%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 463kB","CPUPerc":"2.15%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"813kB / 404kB","PIDs":"65"}
{"BlockIO":"4.1MB / 0B","CPUPerc":"0.07%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.32MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.5MB / 5.87MB","PIDs":"2"}
{"BlockIO":"154MB / 81.6MB","CPUPerc":"8.95%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.96%","MemUsage":"367.5MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"7.96MB / 10.5MB","PIDs":"67"}
{"BlockIO":"8.86MB / 442kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.8MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"38.9kB / 47.2kB","PIDs":"64"}
{"BlockIO":"4.6MB / 10.3MB","CPUPerc":"0.01%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.47%","MemUsage":"37.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"904kB / 1.16MB","PIDs":"11"}
```

```text
2027-01-02T01:42:45.164974+00:00 command: docker stats --no-stream --format {{json .}}
{"BlockIO":"1.11MB / 7.73MB","CPUPerc":"0.06%","Container":"541d80892f48d091d6a7ac4f2b9b2a9cf73c029d692067c1e1013c49c5bb46fc","ID":"541d80892f48","MemPerc":"8.19%","MemUsage":"62.91MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"4.78MB / 494kB","PIDs":"1"}
{"BlockIO":"17.6MB / 4.97MB","CPUPerc":"26.99%","Container":"8a8a611cea804fd4ddda4623973509f1b84dd4e7067be7730f6d7a6658ffaf20","ID":"8a8a611cea80","MemPerc":"6.04%","MemUsage":"479MiB / 7.75GiB","Name":"pms-engine-application-kafka-1","NetIO":"6.39MB / 11.1MB","PIDs":"101"}
{"BlockIO":"12.8MB / 130MB","CPUPerc":"107.38%","Container":"6dd47d467897d10d719e1f3ac49367311b1f8a415f567d33f9424c3dc0b0d501","ID":"6dd47d467897","MemPerc":"69.93%","MemUsage":"2.098GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"89MB / 15MB","PIDs":"456"}
{"BlockIO":"27MB / 197MB","CPUPerc":"1.51%","Container":"3ce68b52107279e92fc4f9373b340e9e99cc9d1733273f37c5784dd2ecf6cf3e","ID":"3ce68b521072","MemPerc":"29.02%","MemUsage":"891.5MiB / 3GiB","Name":"pms-engine-application-flink-jobmanager-1","NetIO":"89.1MB / 87.1MB","PIDs":"158"}
{"BlockIO":"1.2MB / 0B","CPUPerc":"0.07%","Container":"677617821e5229cf48e51f332ea8204c9c83c1e2139222f82c496be7eb0d21af","ID":"677617821e52","MemPerc":"0.35%","MemUsage":"27.55MiB / 7.75GiB","Name":"pms-engine-application-payment-replay-mirror-1","NetIO":"81.3kB / 68.3kB","PIDs":"2"}
{"BlockIO":"4.1kB / 0B","CPUPerc":"0.10%","Container":"85a6c767cda7c826c8673c29c73584492aa598260cd1a284d183bb66a9cd5408","ID":"85a6c767cda7","MemPerc":"13.52%","MemUsage":"34.61MiB / 256MiB","Name":"pms-engine-application-price-history-projector-1","NetIO":"4.81MB / 811kB","PIDs":"2"}
{"BlockIO":"117MB / 252MB","CPUPerc":"0.00%","Container":"f7b34b2d573428c2b977ca8f94ab01a0e451e688fe6c61e45129b486d992b929","ID":"f7b34b2d5734","MemPerc":"0.46%","MemUsage":"36.71MiB / 7.75GiB","Name":"spoki-data-viewer","NetIO":"50.1MB / 25.9MB","PIDs":"2"}
{"BlockIO":"255MB / 479kB","CPUPerc":"0.46%","Container":"24e2dd0cb976411d573349e5e52eb50a54e911ee0b84837068b3f1a98bcb482e","ID":"24e2dd0cb976","MemPerc":"5.46%","MemUsage":"433.5MiB / 7.75GiB","Name":"pms-engine-application-kafka-connect-1","NetIO":"836kB / 425kB","PIDs":"64"}
{"BlockIO":"4.1MB / 0B","CPUPerc":"0.06%","Container":"ab25da965574cda1b98bfdebba52e5e74a2530b64fd73c97d2c13a71ea159a9e","ID":"ab25da965574","MemPerc":"0.80%","MemUsage":"63.32MiB / 7.75GiB","Name":"pms-engine-application-api-1","NetIO":"10.5MB / 5.87MB","PIDs":"2"}
{"BlockIO":"154MB / 81.6MB","CPUPerc":"0.10%","Container":"0b586fa21db0689a3dc31254a2f77777525cc357e086df3df83f5278689c4a9b","ID":"0b586fa21db0","MemPerc":"11.03%","MemUsage":"338.9MiB / 3GiB","Name":"pms-engine-application-localstack-1","NetIO":"7.96MB / 10.5MB","PIDs":"65"}
{"BlockIO":"8.86MB / 455kB","CPUPerc":"0.05%","Container":"24b43211f6bf384b9bb3698246d5bbdf468dcfc278f066f2a8cbf81057e6d19c","ID":"24b43211f6bf","MemPerc":"1.09%","MemUsage":"86.82MiB / 7.75GiB","Name":"pms-engine-application-zookeeper-1","NetIO":"39.3kB / 47.5kB","PIDs":"64"}
{"BlockIO":"4.6MB / 10.3MB","CPUPerc":"1.74%","Container":"f24716798d5f2e21ac5d477dc02361822faa9345cf28dbf0af44748a598e3999","ID":"f24716798d5f","MemPerc":"0.47%","MemUsage":"37.5MiB / 7.75GiB","Name":"pms-engine-application-postgres-1","NetIO":"910kB / 1.17MB","PIDs":"11"}
```

### 2027-01-02T01:42:48.517239+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 2.098GiB / 3GiB 69.93% 109.05%
pms-engine-application-lakehouse-consumer-1 62.91MiB / 768MiB 8.19% 0.06%

exit_code=0
```

## Final acceptance result

The architect-selected memory profile is now habitual in `compose.engine.yml`, rather than opt-in. Runtime and submitter use platform image **0.2**, built and checked locally. `scripts/demo-compose` fixes the standard files/profiles. The compatibility memory overlay may be omitted. Kinesis remains an explicitly separate optional path; this acceptance used the direct synthetic Kafka market publisher.

### Passed

- Both Flink jobs restored from fresh savepoints on the default memory/image configuration, with 17/17 and 7/7 tasks. The derived TaskManager budget is 1728 MiB inside the 3-GiB limit.
- The second complete shutdown/startup, with a graceful Kafka stop before ZooKeeper, succeeded without a Kafka retry or NodeExists. This preserved PostgreSQL, Kafka, DynamoDB and checkpoint volumes; it is not a permanent-host/volume-loss restore test.
- API and DOM calendar show current prices/booked rates for all 30 apartments after restore. Navigation, direct-route reloads, SVG history, mean/update timestamp and the explanation view pass. The explanation fixture also verifies cost/channel detail and escaping.
- Autonomous reservation creation and cancellation occur with both jobs active. The live CDC probe confirms ordered confirmed/cancelled events. Concurrent overlap and cross-portfolio access tests pass.
- A temporary below-floor manager override applied, expired and returned to an ordinary recommendation; its audit remains. Input/staleness/version guards pass.
- At 01:36:01Z the four-zone numeric check passed for three contiguous windows ending 01:25/01:30/01:35Z. Means: Eixample 179.21544475468687 (weight 2507), Gracia 120.4669090909091 (495), Centro 143.5920356037152 (2584), Chamberi 104.78770833333334 (576). These are segment observations across target nights.
- The final new decision `d89f39e8-5761-410f-a6a0-9981911ead97` was found in DynamoDB, Kafka, the UI projection and a real S3 gzip JSONL object. Kafka end, Bronze next offset and UI committed offset all reached **251004**. No topic/offset reset or data purge was used.

### Resources and final operating state

Automatic resource samples captured: **71**. Highest captured TaskManager memory over all phases: **76.13%**, including the initial long-running process before the controlled restart. The 75% warning was emitted and communicated. Highest automatic sample after image 0.2 was activated: **73.03%**. No 80% load-stop marker was triggered. Monitoring was deliberately paused while TaskManager was stopped and producers were already off, then rearmed before load. These measurements include warmup/restarts and must not be presented as one uninterrupted soak.

The final manual resource sample is recorded above. Market and reservation generators are stopped after the test; both jobs, CDC, mirror, UI projection, API, PostgreSQL, Kafka, LocalStack and S3 writer remain available. Therefore fresh price generation is on-demand, and API prices will eventually become pending when their five-minute freshness limit is exceeded. Current start/stop instructions are in `docs/runbooks/on-demand-demo.md`. Temporary keep-awake/monitor processes are being released after documenting the result.

### Genuine open acceptance gap

The strategy probe was repeated with **35 seconds**, exceeding the approved 30-second segment-recalculation target, with no autonomous cost simulator active. Version 8 plus a market tick still did not yield a matching current price; an explicit cost event was required. Stale results were withheld. Original values were restored as **version 9** (margin 0.25, discount 0.04), and their resulting price was verified. Monetary amounts were unchanged. This measured failure is not marked accepted and no automatic cost-replay workaround was added to the product.

Acceptance remains incomplete for autonomous strategy recalculation. Monotonic conditional output under out-of-order input, cross-sink atomicity, production capacity, full host-loss restore and EC2-specific security/credentials remain outside what these successful demo checks establish. Cold booking/cost/window archives, long-range analytics, dbt/MetricFlow and AI remain subsequent work.

The checklist is updated with the evidence and open decisions. No reference repository was modified or pushed during this acceptance task.

### 2027-01-02T01:43:04.181426+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T01:43:04.217745+00:00

```sh
docker inspect pms-engine-application-market-kafka-simulator-1 pms-engine-application-simulator-1 --format '{{.Name}} {{.State.Status}}'
```

```text
/pms-engine-application-market-kafka-simulator-1 exited
/pms-engine-application-simulator-1 exited

exit_code=0
```

## User-requested shutdown after idle CPU observation

2027-01-02T09:03:58.711951+00:00

With market/reservation generators already stopped, a Docker sample showed TaskManager 105.28%, payment mirror 102.78%, UI history projector 125.96% CPU; the full project was approximately 337%. This invalidates any inference that stopping generators alone makes the stack cheap to leave running. The idle CPU cause is not established by this sample.

The user requested shutdown. Highest-CPU containers were stopped first, then the remaining services; Kafka was stopped before ZooKeeper. No volume or topic was deleted. Resource reduction took priority over creating new savepoints; existing savepoints/checkpoints remain on the preserved volume.

```sh
docker stop --timeout 1 pms-engine-application-payment-replay-mirror-1 pms-engine-application-price-history-projector-1 pms-engine-application-flink-taskmanager-1
docker stop --timeout 5 pms-engine-application-lakehouse-consumer-1 pms-engine-application-flink-jobmanager-1 pms-engine-application-kafka-connect-1 pms-engine-application-api-1
docker stop --timeout 60 pms-engine-application-kafka-1
docker stop --timeout 5 pms-engine-application-zookeeper-1 pms-engine-application-localstack-1 pms-engine-application-postgres-1
docker ps --format '{{.Names}} {{.Status}}'
```

All eleven stop operations returned the corresponding container names. Final `docker ps` output was empty: no containers remained running. The earlier acceptance final state is superseded by this shutdown. Do not restart the stack until requested. Investigate idle CPU in the mirror/projector and Flink before claiming an unattended operating profile is acceptable.


## Offline follow-up: idle CPU investigation

The requested stopped-container investigation is documented separately in [Idle CPU investigation](2027-01-02-idle-cpu-investigation.md), including installed dependency versions, raw commands/results, a bounded network-free reproduction, confidence limits, and a proposed remedy awaiting validation. The producer busy-loop defect is present in the mirror and Flink dependencies; the projector requires a separate diagnosis. All containers remain stopped; no runtime fixes were applied.


## Controlled Kafka-client idle acceptance follow-up

The [CPU investigation](2027-01-02-idle-cpu-investigation.md#controlled-run-outcome) now includes built-image validation, a guarded startup abort at 582.82% CPU, a safer sequential retry, and 341.8 seconds of drained full-capacity idle measurement. TaskManager/mirror/projector mean CPU: 5.41%/0.27%/1.16%; max TaskManager memory 60.79%. All lag zero and real-S3 reconciliation passed at offset 251769. Both jobs have fresh savepoints; all services are stopped. This short idle result does not complete strategy-trigger or forced-disconnect acceptance. Pricing option 2 is accepted in ADR 0004 and remains an implementation/state-migration task.


## Later strategy implementation

The previously open strategy-trigger gap is implemented and tested in final image 0.5. See [the dedicated implementation bitácora](2027-01-02-strategy-trigger-implementation.md) for 64 operator tests, strategy/discount-only latency, unchanged financial data, savepoint restoration, the sleep-interrupted trial and final shutdown. The historical findings above are preserved.
