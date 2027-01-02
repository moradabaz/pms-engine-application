# Flink memory investigation

Read-only investigation following the demo cadence experiment. No jobs or memory settings were changed during this investigation.

## Observed deployment

One ARM64 TaskManager, two slots, process budget 2048 MiB, Docker limit 3072 MiB. Both jobs use RocksDB and parallelism 1. Price job is running; market-pulse remains paused from the earlier experiment. Current TaskManager sample: 2.345 GiB / 3 GiB, 112.41% CPU. Earlier two-job baseline: approximately 85–86% memory. No cgroup OOM events were recorded.

Process RSS (KiB): Java 1818128; Python Beam worker 451684. RSS values include shared pages and must not be summed as exact container accounting. The image and host are both ARM64; CPU emulation is not indicated.

TaskManager REST metrics (bytes):

| Metric | Value |
| --- | ---: |
| JVM heap used | 160990416 |
| JVM heap committed / max | 698351616 |
| JVM nonheap used | 267335888 |
| Direct memory used | 248924593 |
| Managed total | 665719939 |
| Managed used | 665719936 |

Heap is approximately 154 MiB used versus 666 MiB committed. Startup Xms and Xmx both equal 697932173 bytes. Managed accounting records reservations/allocations, not a direct measurement of resident Python plus RocksDB memory. Heap, direct, managed and process RSS are overlapping views and cannot be summed.

The JobManager config endpoint reports a TaskManager budget of 1728m, but the actual TaskManager environment/config and derived startup components correspond to 2048m. Use the actual TaskManager process as the authority for its budget; the JobManager config endpoint is not a remote TaskManager configuration dump.

## Evidence commands

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}'
docker exec pms-engine-application-flink-taskmanager-1 ps -eo pid,ppid,rss,args --sort=-rss
docker exec pms-engine-application-flink-taskmanager-1 cat /sys/fs/cgroup/memory.events
docker exec pms-engine-application-flink-taskmanager-1 cat /opt/flink/conf/config.yaml
docker image inspect pms-platform-flink-history:0.1 --format '{{.Architecture}}'
```

JVM metrics were read through the JobManager REST endpoint: list `/taskmanagers`, list `/taskmanagers/{id}/metrics`, then query heap, nonheap, direct, managed-memory and garbage-collector metrics. GC time at the sample was 0 ms/s; this does not establish sustained GC behavior.

## Proposed next experiment

Keep the 3-GiB container limit and two slots. Save both jobs before any recreation and preserve the patched submission image. Use an opt-in platform overlay to specify memory components explicitly, starting with a 512-MiB total JVM heap budget (framework plus task heap), managed memory 512 MiB and network buffers 96 MiB. These are experimental candidates, not validated settings. Preserve native/metaspace overhead and verify Flink's derived startup budget before restoring jobs. Avoid retaining a conflicting fixed total-process setting when configuring task heap and managed memory explicitly, as the Flink documentation recommends.

This targets roughly 200 MiB of configured heap/managed/network budget versus current values; resident savings are unproven. The earlier full-stack baseline needs approximately 185 MiB less resident memory merely to reach 80%, and around 340 MiB less to reach 75%. Therefore this first candidate may be insufficient and must not be called a solution until both jobs run with headroom.

Restore from savepoints, run both jobs with reduced market load and verify checkpoints, source/sink counters, price freshness, window outputs, Bronze offset progress and S3 writes. Monitor container memory, JVM heap/GC, Python RSS and checkpoint durations over a sustained interval. Stop synthetic load at 80%, preserve state, and revert if GC, failures, lag or checkpoint latency worsen. A fresh process may temporarily reduce resident memory; compare after warmup and sustained load rather than immediately after restart.

Do not treat Python managed-memory weights as a hard operating-system RSS limit. Do not disable managed memory or RocksDB safeguards to force a lower reported allocation. If native JVM or Python RSS stays high, profile native allocations, thread count and Python imports/caches before further cuts. Reduce bundle/state caches only with evidence of their contribution. Adding a second TaskManager duplicates JVM overhead and is unlikely to minimize host RAM for this demo.

If tuning cannot fit both jobs below the safety threshold, more real host/container capacity is the fallback. Raising only the container limit changes the percentage without reducing actual RAM and cannot establish host safety.

## References

- https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_setup_tm/
- https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/python/python_config/

Decision status: investigated; candidate tuning experiment proposed, not applied or benchmarked.


## Authorized experimental run

Commands and outputs below are captured directly. Memory stop threshold: 80% of 3 GiB; also stop load on sustained CPU escalation or worker failure.

### 2027-01-01T17:57:51.777136+00:00

```sh
docker stop --timeout 5 pms-engine-application-market-kafka-simulator-run-080be4bf66d1
```

```text
pms-engine-application-market-kafka-simulator-run-080be4bf66d1

exit_code=0
```

### 2027-01-01T17:57:58.331920+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop -p file:///checkpoints/memory-tuning-price b15baabcb7b3e146fa24b7ad692ff612 -m flink-jobmanager:8081
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Suspending job "b15baabcb7b3e146fa24b7ad692ff612" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job b15baabcb7b3e146fa24b7ad692ff612.
Waiting for response...
Savepoint completed. Path: file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c

exit_code=0
```

### 2027-01-01T17:58:08.687863+00:00

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml -f compose.price-history.yml -f compose.flink-memory-experiment.yml --profile cdc --profile engine up -d --no-deps flink-taskmanager
```

```text
time="2027-01-01T18:58:08+01:00" level=warning msg="Found orphan containers (pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-taskmanager-1 Recreate 
 Container pms-engine-application-flink-taskmanager-1 Recreated 
 Container pms-engine-application-flink-taskmanager-1 Starting 
 Container pms-engine-application-flink-taskmanager-1 Started 

exit_code=0
```

### 2027-01-01T17:58:16.279236+00:00

```sh
docker logs --tail 35 pms-engine-application-flink-taskmanager-1
```

```text
2027-01-01 17:58:10,547 INFO  org.apache.flink.runtime.security.token.DelegationTokenReceiverRepository [] - Delegation token receiver hadoopfs loaded and initialized
2027-01-01 17:58:10,547 INFO  org.apache.flink.runtime.security.token.DelegationTokenReceiverRepository [] - Delegation token receiver hbase loaded and initialized
2027-01-01 17:58:10,547 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-prometheus
2027-01-01 17:58:10,547 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-datadog
2027-01-01 17:58:10,547 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-jmx
2027-01-01 17:58:10,547 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-influx
2027-01-01 17:58:10,547 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: external-resource-gpu
2027-01-01 17:58:10,548 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-graphite
2027-01-01 17:58:10,548 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-slf4j
2027-01-01 17:58:10,548 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-otel
2027-01-01 17:58:10,548 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: metrics-statsd
2027-01-01 17:58:10,548 INFO  org.apache.flink.core.plugin.DefaultPluginManager            [] - Plugin loader with ID found, reusing it: s3-fs-hadoop
2027-01-01 17:58:10,549 INFO  org.apache.flink.runtime.security.token.DelegationTokenReceiverRepository [] - Delegation token receiver s3-hadoop loaded and initialized
2027-01-01 17:58:10,549 INFO  org.apache.flink.runtime.security.token.DelegationTokenReceiverRepository [] - Delegation token receivers loaded successfully
2027-01-01 17:58:10,549 INFO  org.apache.flink.runtime.taskexecutor.TaskManagerRunner      [] - Starting TaskManager with ResourceID: 172.19.0.8:36359-41aaa3
2027-01-01 17:58:10,598 INFO  org.apache.flink.runtime.taskexecutor.TaskManagerServices    [] - Temporary file directory '/tmp': total 910 GB, usable 788 GB (86.59% usable)
2027-01-01 17:58:10,599 INFO  org.apache.flink.runtime.io.disk.iomanager.IOManager         [] - Created a new FileChannelManager for spilling of task related data to disk (joins, sorting, ...). Used directories:
	/tmp/flink-io-bd0e3890-9a19-4cf6-b701-127fb412c0bf
2027-01-01 17:58:10,604 INFO  org.apache.flink.runtime.io.network.netty.NettyConfig        [] - NettyConfig [server address: /0.0.0.0, server port range: 0, ssl enabled: false, memory segment size (bytes): 32768, number of server threads: 2 (manual), number of client threads: 2 (manual), server connect backlog: 0 (use Netty's default), client connect timeout (sec): 120, send/receive buffer size (bytes): 0 (use Netty's default)]
2027-01-01 17:58:10,618 INFO  org.apache.flink.runtime.io.network.NettyShuffleServiceFactory [] - Created a new FileChannelManager for storing result partitions of BLOCKING shuffles. Used directories:
	/tmp/flink-netty-shuffle-82ec524e-089f-420e-9c21-1ecafc28668a
2027-01-01 17:58:10,646 INFO  org.apache.flink.runtime.io.network.buffer.NetworkBufferPool [] - Allocated 96 MB for network buffer pool (number of memory segments: 3072, bytes per segment: 32768).
2027-01-01 17:58:10,651 INFO  org.apache.flink.runtime.io.network.NettyShuffleEnvironment  [] - Starting the network environment and its components.
2027-01-01 17:58:10,678 INFO  org.apache.flink.runtime.io.network.netty.NettyClient        [] - Transport type 'auto': using EPOLL.
2027-01-01 17:58:10,679 INFO  org.apache.flink.runtime.io.network.netty.NettyClient        [] - Successful initialization (took 27 ms).
2027-01-01 17:58:10,682 INFO  org.apache.flink.runtime.io.network.netty.NettyServer        [] - Transport type 'auto': using EPOLL.
2027-01-01 17:58:10,695 INFO  org.apache.flink.runtime.io.network.netty.NettyServer        [] - Successful initialization (took 14 ms). Listening on SocketAddress /[0:0:0:0:0:0:0:0]:40011.
2027-01-01 17:58:10,695 INFO  org.apache.flink.runtime.taskexecutor.TaskManagerServices    [] - TaskManager data connection initialized successfully; listening internally on port: 40011
2027-01-01 17:58:10,696 INFO  org.apache.flink.runtime.taskexecutor.KvStateService         [] - Starting the kvState service and its components.
2027-01-01 17:58:10,712 INFO  org.apache.flink.runtime.rpc.pekko.PekkoRpcService           [] - Starting RPC endpoint for org.apache.flink.runtime.taskexecutor.TaskExecutor at pekko://flink/user/rpc/taskmanager_0 .
2027-01-01 17:58:10,724 INFO  org.apache.flink.runtime.taskexecutor.DefaultJobLeaderService [] - Start job leader service.
2027-01-01 17:58:10,725 INFO  org.apache.flink.runtime.filecache.FileCache                 [] - User file cache uses directory /tmp/flink-dist-cache-924e2b7b-c3c2-4112-964a-b34c839e267a
2027-01-01 17:58:10,726 INFO  org.apache.flink.runtime.taskexecutor.TaskExecutor           [] - Connecting to ResourceManager pekko.tcp://flink@flink-jobmanager:6123/user/rpc/resourcemanager_*(00000000000000000000000000000000).
2027-01-01 17:58:10,809 INFO  org.apache.flink.runtime.taskexecutor.TaskExecutor           [] - Resolved ResourceManager address, beginning registration
2027-01-01 17:58:10,826 INFO  org.apache.flink.runtime.taskexecutor.TaskExecutor           [] - Successful registration at resource manager pekko.tcp://flink@flink-jobmanager:6123/user/rpc/resourcemanager_* under registration id 1b9841b462072e95950b6b525a5d49ad.

exit_code=0
```

### 2027-01-01T17:58:16.376993+00:00

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo rss,args --sort=-rss | head -3'
```

```text
  RSS COMMAND
613708 /opt/java/openjdk/bin/java -Xmx536870912 -Xms536870912 -XX:MaxDirectMemorySize=234881024 -XX:MaxMetaspaceSize=268435456 -XX:+IgnoreUnrecognizedVMOptions --add-exports=java.rmi/sun.rmi.registry=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.tree=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED -Djava.security.manager=allow -Dlog.file=/opt/flink/log/flink--taskexecutor-0-c1c57c2d0a8a.log -Dlog4j.configuration=file:/opt/flink/conf/log4j-console.properties -Dlog4j.configurationFile=file:/opt/flink/conf/log4j-console.properties -Dlogback.configurationFile=file:/opt/flink/conf/logback-console.xml -classpath /opt/flink/lib/flink-cep-2.3.0.jar:/opt/flink/lib/flink-connector-files-2.3.0.jar:/opt/flink/lib/flink-csv-2.3.0.jar:/opt/flink/lib/flink-json-2.3.0.jar:/opt/flink/lib/flink-scala_2.12-2.3.0.jar:/opt/flink/lib/flink-sql-connector-kafka.jar:/opt/flink/lib/flink-table-api-java-uber-2.3.0.jar:/opt/flink/lib/flink-table-planner-loader-2.3.0.jar:/opt/flink/lib/flink-table-runtime-2.3.0.jar:/opt/flink/lib/log4j-1.2-api-2.25.3.jar:/opt/flink/lib/log4j-api-2.25.3.jar:/opt/flink/lib/log4j-core-2.25.3.jar:/opt/flink/lib/log4j-layout-template-json-2.25.3.jar:/opt/flink/lib/log4j-slf4j-impl-2.25.3.jar:/opt/flink/lib/flink-dist-2.3.0.jar:::: org.apache.flink.runtime.taskexecutor.TaskManagerRunner --configDir /opt/flink/conf -D taskmanager.memory.network.min=100663296b -D taskmanager.cpu.cores=2.0 -D taskmanager.memory.task.off-heap.size=0b -D taskmanager.memory.jvm-metaspace.size=268435456b -D external-resources=none -D taskmanager.memory.jvm-overhead.min=234881024b -D taskmanager.memory.framework.off-heap.size=134217728b -D taskmanager.memory.network.max=100663296b -D taskmanager.memory.framework.heap.size=134217728b -D taskmanager.memory.managed.size=536870912b -D taskmanager.memory.task.heap.size=402653184b -D taskmanager.numberOfTaskSlots=2 -D taskmanager.memory.jvm-overhead.max=234881024b
 3812 ps -eo rss,args --sort=-rss

exit_code=0
```

### 2027-01-01T17:58:23.608446+00:00

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml -f compose.price-history.yml -f compose.flink-memory-experiment.yml --profile cdc --profile engine run --rm --no-deps -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61 flink-submit
```

```text
time="2027-01-01T18:58:16+01:00" level=warning msg="Found orphan containers (pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-flink-submit-run-ae134eb9fb23 Creating 
 Container pms-engine-application-flink-submit-run-ae134eb9fb23 Created 
Restoring pms-price-engine from file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Using Any for unsupported type: typing.Sequence[~T]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "flink_job_starting", "timestamp": "2027-01-01T17:58:19.292025Z", "level": "info"}
Job has been submitted with JobID 914bfe2d5e17ddafc6233a2009edf3a9
Restoring market-pulse-job from file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Using Any for unsupported type: typing.Sequence[~T]
No module named google.cloud.bigquery_storage_v1. As a result, the ReadFromBigQuery transform *CANNOT* be used with `method=DIRECT_READ`.
PYFLINK_CYTHON_ENABLED is set to False because of pyflink cython extensions import error: cannot import name 'stream_fast' from partially initialized module 'pyflink.fn_execution' (most likely due to a circular import) (/opt/flink/opt/python/pyflink.zip/pyflink/fn_execution/__init__.py)
PYFLINK_CYTHON_ENABLED: False
{"event": "market_pulse_job_starting", "timestamp": "2027-01-01T17:58:22.710949Z", "level": "info"}
Job has been submitted with JobID dae20c2bb557b6971b9d153b321e344a

exit_code=0
```

### 2027-01-01T17:58:31.123698+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1
```

```text
pms-engine-application-flink-taskmanager-1 8.57% 1.851GiB / 3GiB 61.71%

exit_code=0
```

### 2027-01-01T17:58:31.256775+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/jobs/overview
```

```text
{"jobs":[{"jid":"dae20c2bb557b6971b9d153b321e344a","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798826303139,"end-time":-1,"duration":8108,"state":"RUNNING","last-modification":1798826305259,"tasks":{"running":7,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"914bfe2d5e17ddafc6233a2009edf3a9","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798826299699,"end-time":-1,"duration":11548,"state":"RUNNING","last-modification":1798826302497,"tasks":{"running":17,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":0},"pending-operators":0},{"jid":"5cb05d7fe6059964581e2a849b53da7f","name":"market-pulse-job","jobType":"STREAMING","schedulerType":"Default","start-time":1798821532958,"end-time":1798822940021,"duration":1407063,"state":"FINISHED","last-modification":1798822940021,"tasks":{"running":0,"canceling":0,"canceled":0,"total":7,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":7,"initializing":0,"failed":0},"pending-operators":0},{"jid":"b15baabcb7b3e146fa24b7ad692ff612","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798820650230,"end-time":1798826278210,"duration":5627980,"state":"FINISHED","last-modification":1798826278210,"tasks":{"running":0,"canceling":0,"canceled":0,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":17,"initializing":0,"failed":0},"pending-operators":0},{"jid":"2b3ed40c180b29bc487b9d0f3d3a8fd5","name":"pms-price-engine","jobType":"STREAMING","schedulerType":"Default","start-time":1798817937445,"end-time":1798820646455,"duration":2709010,"state":"CANCELED","last-modification":1798820646455,"tasks":{"running":0,"canceling":0,"canceled":16,"total":17,"created":0,"scheduled":0,"deploying":0,"reconciling":0,"finished":0,"initializing":0,"failed":1},"pending-operators":0}]}
exit_code=0
```

### 2027-01-01T17:58:38.274635+00:00

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml -f compose.price-history.yml -f compose.flink-memory-experiment.yml --profile cdc --profile engine --profile market-simulator run -d --name pms-memory-test-market --no-deps market-kafka-simulator
```

```text
time="2027-01-01T18:58:38+01:00" level=warning msg="Found orphan containers (pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-memory-test-market Creating 
 Container pms-memory-test-market Created 
c134c9246d8ed2f8593ae2a887a375431c3d6751e3d300d85337af0f0aa3335e

exit_code=0
```

```text
2027-01-01T17:58:49.891650+00:00 sample=0; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"42.9MB / 127MB","CPUPerc":"17.18%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"67.92%","MemUsage":"2.038GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.3MB / 2.93MB","PIDs":"402"}
{"BlockIO":"9.92MB / 7.75MB","CPUPerc":"0.19%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.53%","MemUsage":"65.54MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"68.6MB / 8.89MB","PIDs":"1"}
```

### 2027-01-01T17:58:59.695442+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 2, "in_progress": 0, "completed": 1, "failed": 1}, "latest_completed": {"className": "completed", "id": 319, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826305259, "latest_ack_timestamp": 1798826305542, "checkpointed_size": 145967, "state_size": 145967, "end_to_end_duration": 283, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-319", "discarded": false}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 2, "in_progress": 0, "completed": 1, "failed": 1}, "latest_completed": {"className": "completed", "id": 301, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826302497, "latest_ack_timestamp": 1798826302588, "checkpointed_size": 611751, "state_size": 611751, "end_to_end_duration": 91, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-301", "discarded": false}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: apartment-segments -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: pricing-strategies -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: cost-definitions -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: cost-allocation-rules -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: company-cost-occurrences -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: owner-contracts -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Source: manual-overrides -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": false, "write-bytes": 0, "write-bytes-complete": false, "read-records": 0, "read-records-complete": false, "write-records": 0, "write-records-complete": false, "accumulated-backpressured-time": 0, "accumulated-idle-time": 0, "accumulated-busy-time": 0.0}}]}
[]

exit_code=0
```

### 2027-01-01T17:59:00.511577+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:220147

exit_code=0
```

### 2027-01-01T17:59:00.611155+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|220083|2027-01-01 17:58:56.030623+00

exit_code=0
```

```text
2027-01-01T17:59:01.139160+00:00 sample=1; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 127MB","CPUPerc":"4.00%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"68.43%","MemUsage":"2.053GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.5MB / 5.43MB","PIDs":"401"}
{"BlockIO":"9.92MB / 7.75MB","CPUPerc":"0.09%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.58%","MemUsage":"65.91MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"69.4MB / 8.94MB","PIDs":"1"}
```

### 2027-01-01T17:59:12.313096+00:00

```sh
docker logs --tail 25 pms-engine-application-flink-taskmanager-1
```

```text
2027-01-01 17:58:32,806 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,806 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,807 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,806 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,806 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,807 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,807 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:32,807 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-price-rebuild-live-v4-0, groupId=pms-price-rebuild-live-v4] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:35,267 INFO  org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.internals.ConsumerCoordinator [] - [Consumer clientId=pms-market-rebuild-1-0, groupId=pms-market-rebuild-1] Discovered group coordinator kafka:29092 (id: 2147483646 rack: null isFenced: false)
2027-01-01 17:58:38,994 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-7
2027-01-01 17:58:38,996 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/apache_beam/runners/worker/sdk_worker.py:919 Creating insecure state channel for localhost:36801.
2027-01-01 17:58:38,997 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/apache_beam/runners/worker/sdk_worker.py:926 State channel established.
2027-01-01 17:58:38,998 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/apache_beam/runners/worker/data_plane.py:822 Creating client data channel for localhost:41731
2027-01-01 17:58:39,000 INFO  org.apache.beam.runners.fnexecution.data.GrpcDataService     [] - Beam Fn Data client connected.
2027-01-01 17:58:39,118 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-25
2027-01-01 17:58:39,593 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-19
2027-01-01 17:58:40,393 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-21
2027-01-01 17:58:41,553 INFO  org.apache.beam.runners.fnexecution.control.FnApiControlClientPoolService [] - getProcessBundleDescriptor request with id 1-3
2027-01-01 17:58:41,641 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/botocore/credentials.py:1252 Found credentials in environment variables.
2027-01-01 17:58:41,687 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:396 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 17:58:41,688 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:618 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.4', 29092)]>: Broker version identified as 2.6
2027-01-01 17:58:41,688 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:457 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-01 17:58:42,123 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:396 <BrokerConnection client_id=kafka-python-producer-1, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 17:58:42,124 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:457 <BrokerConnection client_id=kafka-python-producer-1, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-01 17:58:42,124 INFO  PythonWorker                                                 [] - /app/.venv/lib/python3.11/site-packages/kafka/conn.py:945 <BrokerConnection client_id=kafka-python-producer-1, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 

exit_code=0
```

### 2027-01-01T17:59:12.393236+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 curl -fsS localhost:8081/taskmanagers
```

```text
{"taskmanagers":[{"id":"172.19.0.8:36359-41aaa3","path":"pekko.tcp://flink@172.19.0.8:36359/user/rpc/taskmanager_0","dataPort":40011,"jmxPort":-1,"timeSinceLastHeartbeat":1798826352020,"slotsNumber":2,"freeSlots":0,"assignedTasks":24,"totalResource":{"cpuCores":2.0,"taskHeapMemory":384,"taskOffHeapMemory":0,"managedMemory":512,"networkMemory":96,"extendedResources":{}},"freeResource":{"cpuCores":0.0,"taskHeapMemory":0,"taskOffHeapMemory":0,"managedMemory":0,"networkMemory":0,"extendedResources":{}},"hardware":{"cpuCores":10,"physicalMemory":3221225472,"freeMemory":536870912,"managedMemory":536870912},"memoryConfiguration":{"frameworkHeap":134217728,"taskHeap":402653184,"frameworkOffHeap":134217728,"taskOffHeap":0,"networkMemory":100663296,"managedMemory":536870912,"jvmMetaspace":268435456,"jvmOverhead":234881024,"totalFlinkMemory":1308622848,"totalProcessMemory":1811939328}}]}
exit_code=0
```

```text
2027-01-01T17:59:13.187773+00:00 sample=2; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 127MB","CPUPerc":"7.13%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"68.18%","MemUsage":"2.045GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.6MB / 6.35MB","PIDs":"399"}
{"BlockIO":"9.92MB / 7.75MB","CPUPerc":"0.20%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.58%","MemUsage":"65.91MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"69.7MB / 9.01MB","PIDs":"1"}
```

```text
2027-01-01T17:59:25.232015+00:00 sample=3; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 127MB","CPUPerc":"8.89%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.76%","MemUsage":"2.093GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"91.9MB / 9.09MB","PIDs":"401"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"0.29%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"70.7MB / 9.08MB","PIDs":"1"}
```

```text
2027-01-01T17:59:36.277404+00:00 sample=4; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 127MB","CPUPerc":"12.58%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.40%","MemUsage":"2.082GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.1MB / 10.1MB","PIDs":"402"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"2.50%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.59%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"71.1MB / 9.16MB","PIDs":"1"}
```

```text
2027-01-01T17:59:48.321151+00:00 sample=5; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"3.43%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.21%","MemUsage":"2.076GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.3MB / 11.8MB","PIDs":"399"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"2.73%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"71.7MB / 9.22MB","PIDs":"1"}
```

### 2027-01-01T17:59:55.211376+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 3, "in_progress": 0, "completed": 2, "failed": 1}, "latest_completed": {"className": "completed", "id": 320, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826365260, "latest_ack_timestamp": 1798826365297, "checkpointed_size": 128186, "state_size": 154968, "end_to_end_duration": 37, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-320", "discarded": false}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 4182317, "read-bytes-complete": true, "write-bytes": 2006557, "write-bytes-complete": true, "read-records": 8064, "read-records-complete": true, "write-records": 2016, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 33182, "accumulated-busy-time": 672.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34320, "accumulated-busy-time": 157.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 2015974, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2016, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 32191, "accumulated-busy-time": 2302.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34140, "accumulated-busy-time": 354.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34041, "accumulated-busy-time": 403.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34151, "accumulated-busy-time": 339.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 42, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34044, "accumulated-busy-time": 397.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 3, "in_progress": 0, "completed": 2, "failed": 1}, "latest_completed": {"className": "completed", "id": 302, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826362498, "latest_ack_timestamp": 1798826363215, "checkpointed_size": 217966, "state_size": 630797, "end_to_end_duration": 717, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-302", "discarded": false}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37064, "accumulated-busy-time": 151.0}}, {"name": "Source: apartment-segments -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37056, "accumulated-busy-time": 151.0}}, {"name": "Source: pricing-strategies -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37058, "accumulated-busy-time": 150.0}}, {"name": "Source: cost-definitions -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37076, "accumulated-busy-time": 128.0}}, {"name": "Source: cost-allocation-rules -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37057, "accumulated-busy-time": 154.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37130, "accumulated-busy-time": 77.0}}, {"name": "Source: company-cost-occurrences -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37062, "accumulated-busy-time": 150.0}}, {"name": "Source: owner-contracts -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37105, "accumulated-busy-time": 107.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 45641, "read-bytes-complete": true, "write-bytes": 65536, "write-bytes-complete": true, "read-records": 88, "read-records-complete": true, "write-records": 88, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 36985, "accumulated-busy-time": 221.0}}, {"name": "Source: manual-overrides -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37061, "accumulated-busy-time": 151.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 126, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37051, "accumulated-busy-time": 264.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 126, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37037, "accumulated-busy-time": 272.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 84, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37015, "accumulated-busy-time": 366.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 168, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37037, "accumulated-busy-time": 293.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 126, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 37038, "accumulated-busy-time": 294.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 89200, "read-bytes-complete": true, "write-bytes": 1474560, "write-bytes-complete": true, "read-records": 88, "read-records-complete": true, "write-records": 248, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 36454, "accumulated-busy-time": 820.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 1499050, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 248, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 34131, "accumulated-busy-time": 3197.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "148812562"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "111327784"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "1.1833333333333333"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```text
2027-01-01T18:00:00.126045+00:00 sample=6; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"21.60%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.50%","MemUsage":"2.085GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.5MB / 13.2MB","PIDs":"401"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"1.64%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.59%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"72.1MB / 9.28MB","PIDs":"1"}
```

### 2027-01-01T18:00:05.196159+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
market-pulse-job {"completed": {"className": "completed", "id": 320, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826365260, "latest_ack_timestamp": 1798826365297, "checkpointed_size": 128186, "state_size": 154968, "end_to_end_duration": 37, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-320", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}
Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator {'read-bytes': 4244600, 'read-bytes-complete': True, 'write-bytes': 2037970, 'write-bytes-complete': True, 'read-records': 8184, 'read-records-complete': True, 'write-records': 2046, 'write-records-complete': True, 'accumulated-backpressured-time': 634, 'accumulated-idle-time': 88454, 'accumulated-busy-time': 898.0}
TumblingEventTimeWindows, Map -> Sink: Unnamed {'read-bytes': 2046105, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 2046, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 86713, 'accumulated-busy-time': 3278.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 89, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 0, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 89113, 'accumulated-busy-time': 829.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 89, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 0, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 89097, 'accumulated-busy-time': 842.0}
pms-price-engine {"completed": {"className": "completed", "id": 302, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826362498, "latest_ack_timestamp": 1798826363215, "checkpointed_size": 217966, "state_size": 630797, "end_to_end_duration": 717, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-302", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}
Source: market-price-bridge -> Map, _stream_key_by_map_operator {'read-bytes': 107924, 'read-bytes-complete': True, 'write-bytes': 178231, 'write-bytes-complete': True, 'read-records': 208, 'read-records-complete': True, 'write-records': 208, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 92407, 'accumulated-busy-time': 298.0}
Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator) {'read-bytes': 210813, 'read-bytes-complete': True, 'write-bytes': 4027362, 'write-bytes-complete': True, 'read-records': 208, 'read-records-complete': True, 'write-records': 752, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 90405, 'accumulated-busy-time': 2368.0}
Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed {'read-bytes': 4040661, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 752, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 84041, 'accumulated-busy-time': 8787.0}
taskmanagers {"taskmanagers": [{"id": "172.19.0.8:36359-41aaa3", "path": "pekko.tcp://flink@172.19.0.8:36359/user/rpc/taskmanager_0", "dataPort": 40011, "jmxPort": -1, "timeSinceLastHeartbeat": 1798826402023, "slotsNumber": 2, "freeSlots": 0, "assignedTasks": 24, "totalResource": {"cpuCores": 2.0, "taskHeapMemory": 384, "taskOffHeapMemory": 0, "managedMemory": 512, "networkMemory": 96, "extendedResources": {}}, "freeResource": {"cpuCores": 0.0, "taskHeapMemory": 0, "taskOffHeapMemory": 0, "managedMemory": 0, "networkMemory": 0, "extendedResources": {}}, "hardware": {"cpuCores": 10, "physicalMemory": 3221225472, "freeMemory": 536870912, "managedMemory": 536870912}, "memoryConfiguration": {"frameworkHeap": 134217728, "taskHeap": 402653184, "frameworkOffHeap": 134217728, "taskOffHeap": 0, "networkMemory": 100663296, "managedMemory": 536870912, "jvmMetaspace": 268435456, "jvmOverhead": 234881024, "totalFlinkMemory": 1308622848, "totalProcessMemory": 1811939328}}]}

exit_code=0
```

### 2027-01-01T18:00:05.275117+00:00

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'
```

```text
  PID   RSS COMMAND
    1 1400792 java
  831 427136 python3
 1142 416964 python3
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

### 2027-01-01T18:00:05.525954+00:00

```sh
docker exec pms-engine-application-localstack-1 awslocal dynamodb list-tables
```

```text
{
    "TableNames": [
        "bookings_cancelled_5min",
        "bookings_created_5min",
        "market_pulse_5min",
        "price_decision",
        "stream_checkpoints"
    ]
}

exit_code=0
```

```text
2027-01-01T18:00:12.132191+00:00 sample=7; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"4.22%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.67%","MemUsage":"2.09GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.7MB / 15.7MB","PIDs":"397"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"0.15%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.59%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"73MB / 9.36MB","PIDs":"1"}
```

### 2027-01-01T18:00:12.197325+00:00

```sh
docker exec pms-engine-application-localstack-1 awslocal dynamodb scan --table-name market_pulse_5min --projection-expression window_end --max-items 3
```

```text
{
    "Items": [
        {
            "window_end": {
                "S": "2026-12-28T10:40:00+00:00"
            }
        },
        {
            "window_end": {
                "S": "2026-12-28T10:45:00+00:00"
            }
        },
        {
            "window_end": {
                "S": "2026-12-28T10:50:00+00:00"
            }
        }
    ],
    "Count": 4104,
    "ScannedCount": 4104,
    "ConsumedCapacity": null,
    "NextToken": "eyJFeGNsdXNpdmVTdGFydEtleSI6IG51bGwsICJib3RvX3RydW5jYXRlX2Ftb3VudCI6IDN9"
}

exit_code=0
```

### 2027-01-01T18:00:12.278934+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 sh -c 'grep -i "checkpoint.*fail\|declin.*checkpoint" /opt/flink/log/*log | tail -8'
```

```text
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:2027-01-01 17:02:19,708 WARN  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger or complete checkpoint 319 for job 5cb05d7fe6059964581e2a849b53da7f. (0 consecutive failed attempts so far)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:	at org.apache.flink.runtime.checkpoint.CheckpointCoordinator.receiveDeclineMessage(CheckpointCoordinator.java:1140)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:	at org.apache.flink.runtime.scheduler.ExecutionGraphHandler.lambda$declineCheckpoint$3(ExecutionGraphHandler.java:123)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:Caused by: org.apache.flink.util.SerializedThrowable: org.apache.flink.runtime.checkpoint.CheckpointException: Task name with subtask : Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator (1/1)#0 Failure reason: Checkpoint was declined (task is closing)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:	at org.apache.flink.runtime.taskmanager.Task.declineCheckpoint(Task.java:1463)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:	at org.apache.flink.runtime.taskmanager.Task.declineCheckpoint(Task.java:1456)
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:2027-01-01 17:58:22,321 INFO  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger checkpoint for job 914bfe2d5e17ddafc6233a2009edf3a9 since Checkpoint triggering task Source: payment-events -> Map, _stream_key_by_map_operator (1/1) of job 914bfe2d5e17ddafc6233a2009edf3a9 is not being executed at the moment. Aborting checkpoint. Failure reason: Not all required tasks are currently running..
/opt/flink/log/flink--standalonesession-1-15f2a4130243.log:2027-01-01 17:58:25,207 INFO  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger checkpoint for job dae20c2bb557b6971b9d153b321e344a since Checkpoint triggering task Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator (1/1) of job dae20c2bb557b6971b9d153b321e344a is not being executed at the moment. Aborting checkpoint. Failure reason: Not all required tasks are currently running..

exit_code=0
```

```text
2027-01-01T18:00:23.179945+00:00 sample=8; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"27.74%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.37%","MemUsage":"2.081GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"92.9MB / 16.8MB","PIDs":"400"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"0.07%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.02MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"73.4MB / 9.4MB","PIDs":"1"}
```

```text
2027-01-01T18:00:34.228465+00:00 sample=9; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"14.29%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.41%","MemUsage":"2.082GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93MB / 18MB","PIDs":"400"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"1.02%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.02MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"73.8MB / 9.47MB","PIDs":"1"}
```

```text
2027-01-01T18:00:46.263159+00:00 sample=10; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"105.08%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.98%","MemUsage":"2.099GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.3MB / 20.6MB","PIDs":"399"}
{"BlockIO":"11.5MB / 7.75MB","CPUPerc":"1.72%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.01MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"74.8MB / 9.54MB","PIDs":"1"}
```

### 2027-01-01T18:00:56.706776+00:00

```sh
docker exec pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -c 'import boto3; d=boto3.client("dynamodb",endpoint_url="http://localstack:4566",region_name="eu-west-1",aws_access_key_id="test",aws_secret_access_key="test"); rows=[]; kw={"TableName":"market_pulse_5min","ProjectionExpression":"window_end"};
while True:
 r=d.scan(**kw); rows.extend(x["window_end"]["S"] for x in r["Items"] if "window_end" in x)
 if "LastEvaluatedKey" not in r:break
 kw["ExclusiveStartKey"]=r["LastEvaluatedKey"]
print("window_rows=",len(rows),"latest=",max(rows) if rows else None)'
```

```text
window_rows= 4122 latest= 2027-01-01T18:00:00+00:00

exit_code=0
```

```text
2027-01-01T18:00:58.301959+00:00 sample=11; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"111.52%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.75%","MemUsage":"2.093GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.5MB / 21.8MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"13.41%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"75.5MB / 9.61MB","PIDs":"1"}
```

### 2027-01-01T18:01:05.306806+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:221275

exit_code=0
```

### 2027-01-01T18:01:05.397057+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|221275|2027-01-01 18:01:03.655808+00

exit_code=0
```

### 2027-01-01T18:01:05.502451+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
market-pulse-job {"completed": {"className": "completed", "id": 321, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826425260, "latest_ack_timestamp": 1798826425297, "checkpointed_size": 123707, "state_size": 158986, "end_to_end_duration": 37, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-321", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 318, "restore_timestamp": 1798826303154, "is_savepoint": true, "external_path": "file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61"}}
Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator {'read-bytes': 4244600, 'read-bytes-complete': True, 'write-bytes': 2037970, 'write-bytes-complete': True, 'read-records': 8184, 'read-records-complete': True, 'write-records': 2046, 'write-records-complete': True, 'accumulated-backpressured-time': 634, 'accumulated-idle-time': 88454, 'accumulated-busy-time': 898.0}
TumblingEventTimeWindows, Map -> Sink: Unnamed {'read-bytes': 2046105, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 2046, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 86713, 'accumulated-busy-time': 3278.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 89, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 0, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 89113, 'accumulated-busy-time': 829.0}
TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map) {'read-bytes': 89, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 0, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 89097, 'accumulated-busy-time': 842.0}
pms-price-engine {"completed": {"className": "completed", "id": 303, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826422499, "latest_ack_timestamp": 1798826422547, "checkpointed_size": 215463, "state_size": 646282, "end_to_end_duration": 48, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-303", "discarded": false}, "savepoint": null, "failed": null, "restored": {"id": 300, "restore_timestamp": 1798826299724, "is_savepoint": true, "external_path": "file:/checkpoints/memory-tuning-price/savepoint-b15baa-36231c3b963c"}}
Source: market-price-bridge -> Map, _stream_key_by_map_operator {'read-bytes': 107924, 'read-bytes-complete': True, 'write-bytes': 178231, 'write-bytes-complete': True, 'read-records': 208, 'read-records-complete': True, 'write-records': 208, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 92407, 'accumulated-busy-time': 298.0}
Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator) {'read-bytes': 210813, 'read-bytes-complete': True, 'write-bytes': 4027362, 'write-bytes-complete': True, 'read-records': 208, 'read-records-complete': True, 'write-records': 752, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 90405, 'accumulated-busy-time': 2368.0}
Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed {'read-bytes': 4040661, 'read-bytes-complete': True, 'write-bytes': 0, 'write-bytes-complete': True, 'read-records': 752, 'read-records-complete': True, 'write-records': 0, 'write-records-complete': True, 'accumulated-backpressured-time': 0, 'accumulated-idle-time': 84041, 'accumulated-busy-time': 8787.0}
taskmanagers {"taskmanagers": [{"id": "172.19.0.8:36359-41aaa3", "path": "pekko.tcp://flink@172.19.0.8:36359/user/rpc/taskmanager_0", "dataPort": 40011, "jmxPort": -1, "timeSinceLastHeartbeat": 1798826462022, "slotsNumber": 2, "freeSlots": 0, "assignedTasks": 24, "totalResource": {"cpuCores": 2.0, "taskHeapMemory": 384, "taskOffHeapMemory": 0, "managedMemory": 512, "networkMemory": 96, "extendedResources": {}}, "freeResource": {"cpuCores": 0.0, "taskHeapMemory": 0, "taskOffHeapMemory": 0, "managedMemory": 0, "networkMemory": 0, "extendedResources": {}}, "hardware": {"cpuCores": 10, "physicalMemory": 3221225472, "freeMemory": 536870912, "managedMemory": 536870912}, "memoryConfiguration": {"frameworkHeap": 134217728, "taskHeap": 402653184, "frameworkOffHeap": 134217728, "taskOffHeap": 0, "networkMemory": 100663296, "managedMemory": 536870912, "jvmMetaspace": 268435456, "jvmOverhead": 234881024, "totalFlinkMemory": 1308622848, "totalProcessMemory": 1811939328}}]}

exit_code=0
```

```text
2027-01-01T18:01:10.084557+00:00 sample=12; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"104.98%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.78%","MemUsage":"2.093GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.6MB / 24.2MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"76.3MB / 9.67MB","PIDs":"1"}
```

```text
2027-01-01T18:01:22.103114+00:00 sample=13; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 128MB","CPUPerc":"107.06%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.99%","MemUsage":"2.1GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"93.8MB / 25.2MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"76.7MB / 9.73MB","PIDs":"1"}
```

```text
2027-01-01T18:01:34.136080+00:00 sample=14; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 129MB","CPUPerc":"105.48%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.82%","MemUsage":"2.094GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.1MB / 28.5MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.13%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"77.8MB / 9.82MB","PIDs":"1"}
```

```text
2027-01-01T18:01:46.163974+00:00 sample=15; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 129MB","CPUPerc":"108.37%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.89%","MemUsage":"2.097GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.3MB / 29.5MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.11%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"78.2MB / 9.88MB","PIDs":"1"}
```

```text
2027-01-01T18:01:58.192343+00:00 sample=16; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 129MB","CPUPerc":"107.29%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"69.86%","MemUsage":"2.096GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.4MB / 31.6MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"3.61%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"79MB / 9.94MB","PIDs":"1"}
```

### 2027-01-01T18:02:00.985102+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 5, "in_progress": 0, "completed": 4, "failed": 1}, "latest_completed": {"className": "completed", "id": 322, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826485262, "latest_ack_timestamp": 1798826485279, "checkpointed_size": 124952, "state_size": 163747, "end_to_end_duration": 17, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-322", "discarded": false}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 4348400, "read-bytes-complete": true, "write-bytes": 2070074, "write-bytes-complete": true, "read-records": 8384, "read-records-complete": true, "write-records": 2096, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 158613, "accumulated-busy-time": 1037.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 160184, "accumulated-busy-time": 91.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 2096259, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2096, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 156700, "accumulated-busy-time": 3589.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 127, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 160206, "accumulated-busy-time": 84.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 127, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 160003, "accumulated-busy-time": 237.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 127, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 160212, "accumulated-busy-time": 76.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 127, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 160016, "accumulated-busy-time": 221.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 5, "in_progress": 0, "completed": 4, "failed": 1}, "latest_completed": {"className": "completed", "id": 304, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826482501, "latest_ack_timestamp": 1798826485126, "checkpointed_size": 370924, "state_size": 613841, "end_to_end_duration": 2625, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-304", "discarded": false}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162890, "accumulated-busy-time": 122.0}}, {"name": "Source: apartment-segments -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162897, "accumulated-busy-time": 109.0}}, {"name": "Source: pricing-strategies -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162888, "accumulated-busy-time": 116.0}}, {"name": "Source: cost-definitions -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162897, "accumulated-busy-time": 104.0}}, {"name": "Source: cost-allocation-rules -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162901, "accumulated-busy-time": 108.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162901, "accumulated-busy-time": 105.0}}, {"name": "Source: company-cost-occurrences -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162943, "accumulated-busy-time": 67.0}}, {"name": "Source: owner-contracts -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162960, "accumulated-busy-time": 50.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 211724, "read-bytes-complete": true, "write-bytes": 398073, "write-bytes-complete": true, "read-records": 408, "read-records-complete": true, "write-records": 408, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162690, "accumulated-busy-time": 314.0}}, {"name": "Source: manual-overrides -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162886, "accumulated-busy-time": 122.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 354, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162929, "accumulated-busy-time": 184.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 354, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162923, "accumulated-busy-time": 183.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 236, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162892, "accumulated-busy-time": 286.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 472, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162942, "accumulated-busy-time": 184.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 354, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 162946, "accumulated-busy-time": 182.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 413436, "read-bytes-complete": true, "write-bytes": 7814043, "write-bytes-complete": true, "read-records": 408, "read-records-complete": true, "write-records": 1440, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 158696, "accumulated-busy-time": 4375.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 7827469, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 1440, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 144008, "accumulated-busy-time": 19119.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "149156639"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "132708816"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.11666666666666667"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

```text
2027-01-01T18:02:10.091430+00:00 sample=17; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 129MB","CPUPerc":"109.50%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.43%","MemUsage":"2.113GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.7MB / 33.9MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.09%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"79.8MB / 10MB","PIDs":"1"}
```

```text
2027-01-01T18:02:22.101686+00:00 sample=18; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 129MB","CPUPerc":"117.73%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.71%","MemUsage":"2.121GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"94.9MB / 36MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.19%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"80.6MB / 10.1MB","PIDs":"1"}
```

### 2027-01-01T18:02:32.935590+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:222091

exit_code=0
```

### 2027-01-01T18:02:33.026083+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|222091|2027-01-01 18:02:31.521464+00

exit_code=0
```

```text
2027-01-01T18:02:34.134949+00:00 sample=19; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"107.67%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.03%","MemUsage":"2.101GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.1MB / 37.4MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.07%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"81MB / 10.1MB","PIDs":"1"}
```

### 2027-01-01T18:02:39.420507+00:00

```sh
docker exec pms-engine-application-flink-taskmanager-1 sh -c 'cat /sys/fs/cgroup/memory.events; ps -eo pid,rss,comm --sort=-rss | head -8'
```

```text
low 0
high 0
max 0
oom 0
oom_kill 0
oom_group_kill 0
  PID   RSS COMMAND
    1 1373836 java
  831 428368 python3
 1142 418304 python3
  830 11780 bash
 1141 11776 bash
  832  8168 tee
 1143  8168 tee

exit_code=0
```

### 2027-01-01T18:02:39.457779+00:00

```sh
curl -fsS http://127.0.0.1:8090/api/health
```

```text
{"status":"ok","pricing_engine":"configured"}
exit_code=0
```

### 2027-01-01T18:02:39.494051+00:00

```sh
git diff --check -- compose.flink-memory-experiment.yml docs/reports/2027-01-01-flink-memory-investigation.md docs/runbooks/flink-memory-experiment.md
```

```text

exit_code=0
```

```text
2027-01-01T18:02:46.162347+00:00 sample=20; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"123.45%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.18%","MemUsage":"2.106GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.4MB / 40.1MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"3.92%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.05MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"81.8MB / 10.2MB","PIDs":"1"}
```

```text
2027-01-01T18:02:58.196554+00:00 sample=21; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"109.23%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.33%","MemUsage":"2.11GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.5MB / 41.3MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.93%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"82.5MB / 10.3MB","PIDs":"1"}
```

```text
2027-01-01T18:03:10.131553+00:00 sample=22; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"106.70%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.37%","MemUsage":"2.111GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.7MB / 43.4MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"83.3MB / 10.4MB","PIDs":"1"}
```

```text
2027-01-01T18:03:22.108515+00:00 sample=23; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"110.42%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.29%","MemUsage":"2.109GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"95.9MB / 44.3MB","PIDs":"401"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"83.7MB / 10.4MB","PIDs":"1"}
```

```text
2027-01-01T18:03:34.143508+00:00 sample=24; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"106.13%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.05%","MemUsage":"2.101GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.2MB / 47.1MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.34%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"84.6MB / 10.5MB","PIDs":"1"}
```

```text
2027-01-01T18:03:45.171811+00:00 sample=25; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"107.25%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.11%","MemUsage":"2.103GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.3MB / 48.1MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.24%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"85MB / 10.6MB","PIDs":"1"}
```

```text
2027-01-01T18:03:57.202483+00:00 sample=26; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"123.40%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.18%","MemUsage":"2.105GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.5MB / 49.7MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.86%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"85.7MB / 10.6MB","PIDs":"1"}
```

```text
2027-01-01T18:04:09.243365+00:00 sample=27; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"108.17%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.25%","MemUsage":"2.108GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.8MB / 51.4MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.06%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.05MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"86.3MB / 10.7MB","PIDs":"1"}
```

```text
2027-01-01T18:04:21.128702+00:00 sample=28; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 130MB","CPUPerc":"111.64%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.12%","MemUsage":"2.104GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"96.9MB / 53.2MB","PIDs":"399"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"1.25%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.04MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"87MB / 10.8MB","PIDs":"1"}
```

```text
2027-01-01T18:04:33.161181+00:00 sample=29; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 131MB","CPUPerc":"107.06%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.60%","MemUsage":"2.118GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"97.1MB / 54.5MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"0.97%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.05MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"87.4MB / 10.8MB","PIDs":"1"}
```

```text
2027-01-01T18:04:45.193322+00:00 sample=30; command: docker stats --no-stream --format {{json .}} pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
{"BlockIO":"43.3MB / 131MB","CPUPerc":"121.31%","Container":"pms-engine-application-flink-taskmanager-1","ID":"c1c57c2d0a8a","MemPerc":"70.25%","MemUsage":"2.107GiB / 3GiB","Name":"pms-engine-application-flink-taskmanager-1","NetIO":"97.4MB / 56.9MB","PIDs":"400"}
{"BlockIO":"11.8MB / 7.75MB","CPUPerc":"3.73%","Container":"pms-engine-application-lakehouse-consumer-1","ID":"32fed123a776","MemPerc":"8.60%","MemUsage":"66.05MiB / 768MiB","Name":"pms-engine-application-lakehouse-consumer-1","NetIO":"88MB / 10.9MB","PIDs":"1"}
```

### 2027-01-01T18:05:01.981435+00:00

```sh
docker exec -i pms-engine-application-flink-jobmanager-1 python3 -
```

```text
{"job": "market-pulse-job", "id": "dae20c2bb557b6971b9d153b321e344a", "state": "RUNNING", "tasks": {"running": 7, "canceling": 0, "canceled": 0, "total": 7, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 8, "in_progress": 0, "completed": 7, "failed": 1}, "latest_completed": {"className": "completed", "id": 325, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826665263, "latest_ack_timestamp": 1798826665276, "checkpointed_size": 124100, "state_size": 153546, "end_to_end_duration": 13, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 7, "num_acknowledged_subtasks": 7, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/market-pulse/dae20c2bb557b6971b9d153b321e344a/chk-325", "discarded": false}, "vertices": [{"name": "Source: market-price-bridge -> Map, Filter, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 4443847, "read-bytes-complete": true, "write-bytes": 2116165, "write-bytes-complete": true, "read-records": 8568, "read-records-complete": true, "write-records": 2142, "write-records-complete": true, "accumulated-backpressured-time": 634, "accumulated-idle-time": 213805, "accumulated-busy-time": 1322.0}}, {"name": "Source: booking-events -> Map -> (_stream_key_by_map_operator, Filter, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 18, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 215725, "accumulated-busy-time": 27.0}}, {"name": "TumblingEventTimeWindows, Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 2142383, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 2142, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 211597, "accumulated-busy-time": 4169.0}}, {"name": "KEYED PROCESS, async wait operator, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 165, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 215347, "accumulated-busy-time": 420.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 165, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 215304, "accumulated-busy-time": 413.0}}, {"name": "KEYED PROCESS, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 165, "read-bytes-complete": true, "write-bytes": 9, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 215353, "accumulated-busy-time": 411.0}}, {"name": "TumblingEventTimeWindows -> (Map -> Sink: Unnamed, Map, Map)", "status": "RUNNING", "metrics": {"read-bytes": 165, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 215286, "accumulated-busy-time": 428.0}}]}
{"job": "pms-price-engine", "id": "914bfe2d5e17ddafc6233a2009edf3a9", "state": "RUNNING", "tasks": {"running": 17, "canceling": 0, "canceled": 0, "total": 17, "created": 0, "scheduled": 0, "deploying": 0, "reconciling": 0, "finished": 0, "initializing": 0, "failed": 0}, "checkpoint_counts": {"restored": 1, "total": 8, "in_progress": 0, "completed": 7, "failed": 1}, "latest_completed": {"className": "completed", "id": 307, "status": "COMPLETED", "is_savepoint": false, "savepointFormat": null, "trigger_timestamp": 1798826662502, "latest_ack_timestamp": 1798826662524, "checkpointed_size": 220708, "state_size": 618749, "end_to_end_duration": 22, "alignment_buffered": 0, "processed_data": 0, "persisted_data": 0, "num_subtasks": 17, "num_acknowledged_subtasks": 17, "checkpoint_type": "CHECKPOINT", "tasks": {}, "external_path": "file:/checkpoints/price-engine-payment-replay/914bfe2d5e17ddafc6233a2009edf3a9/chk-307", "discarded": false}, "vertices": [{"name": "Source: payment-events -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218407, "accumulated-busy-time": 81.0}}, {"name": "Source: apartment-segments -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218412, "accumulated-busy-time": 70.0}}, {"name": "Source: pricing-strategies -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218405, "accumulated-busy-time": 76.0}}, {"name": "Source: cost-definitions -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218415, "accumulated-busy-time": 62.0}}, {"name": "Source: cost-allocation-rules -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218288, "accumulated-busy-time": 197.0}}, {"name": "Source: bookings -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218290, "accumulated-busy-time": 193.0}}, {"name": "Source: company-cost-occurrences -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218334, "accumulated-busy-time": 152.0}}, {"name": "Source: owner-contracts -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218344, "accumulated-busy-time": 143.0}}, {"name": "Source: market-price-bridge -> Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 307171, "read-bytes-complete": true, "write-bytes": 592515, "write-bytes-complete": true, "read-records": 592, "read-records-complete": true, "write-records": 592, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 217074, "accumulated-busy-time": 1406.0}}, {"name": "Source: manual-overrides -> Map", "status": "RUNNING", "metrics": {"read-bytes": 0, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218426, "accumulated-busy-time": 59.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 468, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218337, "accumulated-busy-time": 252.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 468, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218324, "accumulated-busy-time": 258.0}}, {"name": "Keyed Co-Process, Map, _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 312, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218295, "accumulated-busy-time": 359.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 624, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218323, "accumulated-busy-time": 280.0}}, {"name": "Keyed-Co-Process-Broadcast -> _stream_key_by_map_operator", "status": "RUNNING", "metrics": {"read-bytes": 468, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 0, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 218322, "accumulated-busy-time": 283.0}}, {"name": "Keyed Co-Process -> (Map, Map -> Sink: Print to Std. Out, _stream_key_by_map_operator)", "status": "RUNNING", "metrics": {"read-bytes": 599842, "read-bytes-complete": true, "write-bytes": 10481774, "write-bytes-complete": true, "read-records": 592, "read-records-complete": true, "write-records": 1880, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 212076, "accumulated-busy-time": 6472.0}}, {"name": "Keyed-Co-Process-Broadcast -> Map -> Sink: Unnamed", "status": "RUNNING", "metrics": {"read-bytes": 10493215, "read-bytes-complete": true, "write-bytes": 0, "write-bytes-complete": true, "read-records": 1880, "read-records-complete": true, "write-records": 0, "write-records-complete": true, "accumulated-backpressured-time": 0, "accumulated-idle-time": 186906, "accumulated-busy-time": 31697.0}}]}
[{"id": "Status.JVM.Memory.Heap.Committed", "value": "536870912"}, {"id": "Status.Flink.Memory.Managed.Used", "value": "536870910"}, {"id": "Status.JVM.Memory.Direct.MemoryUsed", "value": "149689119"}, {"id": "Status.JVM.Memory.Heap.Max", "value": "536870912"}, {"id": "Status.JVM.Memory.Heap.Used", "value": "272169424"}, {"id": "Status.JVM.GarbageCollector.All.TimeMsPerSecond", "value": "0.0"}, {"id": "Status.Flink.Memory.Managed.Total", "value": "536870912"}]

exit_code=0
```

### 2027-01-01T18:05:02.848930+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:223531

exit_code=0
```

### 2027-01-01T18:05:02.940312+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|223467|2027-01-01 18:04:57.200756+00

exit_code=0
```

### 2027-01-01T18:05:02.978776+00:00

```sh
docker logs --tail 4 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-01 18:04:32,558 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16328 next_offset=223219 write_ms=357
2027-01-01 18:04:40,689 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16436 next_offset=223283 write_ms=252
2027-01-01 18:04:48,651 INFO Bronze batch persisted; records=120 objects=1 compressed_bytes=29488 next_offset=223403 write_ms=313
2027-01-01 18:04:57,201 INFO Bronze batch persisted; records=64 objects=1 compressed_bytes=16640 next_offset=223467 write_ms=799

exit_code=0
```

### 2027-01-01T18:05:18.252398+00:00

```sh
docker stop --timeout 5 pms-memory-test-market
```

```text
pms-memory-test-market

exit_code=0
```

### 2027-01-01T18:05:20.109453+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1
```

```text
pms-engine-application-flink-taskmanager-1 106.11% 2.107GiB / 3GiB 70.22%

exit_code=0
```

### 2027-01-01T18:05:20.381454+00:00

```sh
docker exec pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -c 'import boto3; d=boto3.client("dynamodb",endpoint_url="http://localstack:4566",region_name="eu-west-1",aws_access_key_id="test",aws_secret_access_key="test"); rows=[]; kw={"TableName":"market_pulse_5min","ProjectionExpression":"window_end"};
while True:
 r=d.scan(**kw); rows.extend(x["window_end"]["S"] for x in r["Items"] if "window_end" in x)
 if "LastEvaluatedKey" not in r:break
 kw["ExclusiveStartKey"]=r["LastEvaluatedKey"]
print("window_rows=",len(rows),"latest=",max(rows) if rows else None)'
```

```text
window_rows= 4122 latest= 2027-01-01T18:00:00+00:00

exit_code=0
```

### 2027-01-01T18:05:44.285875+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:223659

exit_code=0
```

### 2027-01-01T18:05:44.385138+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|223659|2027-01-01 18:05:20.793029+00

exit_code=0
```

## Experimental result and defense notes

The 31 automatic samples from 17:58:49Z to 18:04:45Z stayed below the 80% stop threshold. Both restored jobs remained RUNNING (17/17 and 7/7 tasks), each completing seven checkpoints at the 18:05 check. Each recorded one initial trigger failure because source tasks were not yet executing; the JobManager log captured that reason. No cgroup OOM events were recorded. The market simulator ran from approximately 17:58:39Z until its controlled stop shortly after 18:05Z. Both jobs remain active with the experimental overlay, and synthetic market load is now stopped. This was a bounded test, not an unattended stability trial.

The final TaskManager sample was 2.107 GiB / 3 GiB (70.22%), CPU 106.11% of one core. The sample peak was 70.71%. Before the experiment, the previously observed two-job baseline was 85–86%; the observed difference is roughly 15 percentage points or 450–500 MiB. This is a before/after comparison across a restart and several configuration changes, not a heap-only controlled experiment. CPU returned to roughly one core after warmup, so the early low CPU readings must not be presented as a sustained CPU improvement.

The key engineering finding is that workload throttling reduced event volume without materially changing the worker memory baseline. Inspecting memory components then identified a JVM heap committed at approximately 666 MiB with only 154 MiB used in that snapshot. The experiment reduced total JVM heap to 512 MiB, managed memory to 512 MiB, and network buffers to 96 MiB while retaining the 3-GiB container limit. Actual derived process budget is 1728 MiB. Native memory and both Python workers still contribute to container consumption.

At the last JVM metric sample, heap use was 272169424 bytes of 536870912 committed (about 260 of 512 MiB), and sampled GC time was 0 ms/s. A larger used heap than the original snapshot is normal across different workloads and collection cycles; it does not invalidate the reduction in the committed ceiling. Committed heap is capacity available to the JVM, not an exact measurement of physical RAM resident in the container. RSS, direct-memory and managed-memory accounting overlap and must not be summed.

Evidence confirms new price decisions reached Bronze/S3 during the run, including an exact Kafka/Bronze match at 222091 at 18:02:31Z. The later 223531/223467 sample was one 64-record batch behind during production. DynamoDB contained market-window rows ending at 18:00Z after restoration. The final window scan still showed 18:00Z; this experiment does not validate continuous 15-minute aggregate freshness or live booking/cancellation branches, since no reservation simulator was activated.

Decision: retain this as a successful short demo experiment and keep the overlay opt-in. Before calling it sustained stability, run a longer guarded soak test covering several five-minute windows, confirm both booking and market outputs, and repeat a controlled restart with the overlay. To isolate the heap contribution, compare fresh starts under the same workload with only one memory component changed at a time. No production capacity or EC2 size is validated by this run.

Final drain verification: Kafka price-decision partition 0 log end and Bronze next offset both reached **223659** after stopping the generator. No offset reset or deletion was used.

### Suggested wording for the technical defense

“We first reduced the synthetic event rate. That lowered traffic but did not solve the memory baseline. We then measured JVM heap, native/direct memory, Python worker RSS and the container limit separately. The JVM had about 666 MiB committed to heap while only 154 MiB were used in that snapshot. We tested an explicit memory distribution and restored both jobs from savepoints. Across 31 samples, container memory stayed between 67.92% and 70.71%, compared with the earlier two-job baseline of 85–86%. Both jobs completed checkpoints and the price-history sink caught up to Kafka. The result supports the configuration for a short demo, while a longer soak and a one-variable comparison are still required to isolate the heap contribution and validate sustained stability.”

### 2027-01-01T19:27:28.940341+00:00

```sh
python3 scripts/start_aws_history.py --profile personal --bucket pms-demo-history-20261228105830889900000001 --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build --consumer-name pms-price-history-bronze-v1 --batch-size 1500
```

```text
time="2027-01-01T20:27:26+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04, pms-engine-application-payment-replay-mirror-1) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-run-934badd59856 Creating 
 Container pms-engine-application-lakehouse-consumer-run-934badd59856 Created 
2027-01-01 19:27:27,625 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 19:27:27,626 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.4', 29092)]>: Broker version identified as 2.6
2027-01-01 19:27:27,626 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-01 19:27:27,627 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-01 19:27:27,627 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-01 19:27:27,627 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 
2027-01-01 19:27:27,730 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=238259
Starting history consumer with temporary credentials expiring at 2027-01-01T20:27:28+00:00
time="2027-01-01T20:27:28+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04, pms-engine-application-payment-replay-mirror-1) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-1 Recreate 
 Container pms-engine-application-lakehouse-consumer-1 Recreated 
 Container pms-engine-application-lakehouse-consumer-1 Starting 
 Container pms-engine-application-lakehouse-consumer-1 Started 

exit_code=0
```
