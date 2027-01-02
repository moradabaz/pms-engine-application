# Investigation log: Kafka price history to S3

**Date:** 2027-01-01 (UTC)
**Repository:** `pms-engine-application`
**Purpose:** Record the investigation in chronological order: what was checked, the commands and outputs available, the interpretation at each step, and the final provisional recommendation.

> This is an investigation history, not a clean-room benchmark report. The original terminal activity did not preserve one complete raw transcript: some output was truncated by the tool. Output shown as “captured” is transcribed from the terminal result; any summarized observation is labeled as such. No credentials or tokens are included.

## 1. Start with the question

The design question was whether Kafka was producing price decisions faster than the S3 history consumer could persist them, and what the measured evidence said about adding partitions, increasing resources, or applying backpressure.

The earlier working recommendation was provisional: keep the current single partition for the first cut, do not add a partition as an emergency way to move old records, and measure production, sink progress, and resource use before choosing a scaling change.

## 2. Establish the baseline from the earlier recovery

Before the new controlled run, the available topic and log measurements were:

```text
Topic: price-decision-events.v1
Partition count: 1
Replication factor: 1
retention.ms: 86400000 (24 hours)
retention.bytes: 2147483648 (2 GiB per partition)
segment.bytes: 67108864 (64 MiB)
Retained range: [163122, 188323)
Records in retained range: 25201
Reported partition log size: 134928553 bytes
```

That gives a rough historical average of `134928553 / 25201 ≈ 5.35 KB/record`. It is only an approximation because event size and compression vary.

The earlier short sample had shown about 600 records in 10 seconds, or 3,600/minute. We had already identified that as too short to use as a sustained producer rate. The old consumer catch-up had persisted 16,081 records through offset `188323`; observed 1,000-record batch intervals were around 64–77 seconds (roughly 0.8–0.95k/minute), with a final batch of 81. Those observations were also short and variable.

This baseline suggested a possible producer/sink imbalance, but it was not enough to confirm a recommendation. A fresh bounded measurement was needed.

## 3. Check what is running before the measurement

I first checked the repository and located the Compose files and current ADR:

```sh
pwd && git status --short && rg --files | rg '0003-kafka-history-backpressure-and-scaling.md|docker-compose|compose' | head -40
```

Captured working directory:

```text
/Users/morad/Projects/pms-engine-application
```

Then I tried to inspect Compose directly:

```sh
docker compose ps --format json
```

The first attempt was denied by the local Docker socket permission boundary:

```text
permission denied while trying to connect to the Docker API at unix:///Users/morad/.docker/run/docker.sock
```

I retried the read-only Docker inspection with the approved Docker access. The JSON form returned verbose labels and the tool truncated the output, so I switched to a compact service listing and point-in-time resource sample:

```sh
docker compose ps --format '{{.Service}} {{.Name}} {{.State}}'
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'
```

Captured service listing:

```text
api pms-engine-application-api-1 running
flink-jobmanager pms-engine-application-flink-jobmanager-1 running
flink-taskmanager pms-engine-application-flink-taskmanager-1 running
kafka pms-engine-application-kafka-1 running
lakehouse-consumer pms-engine-application-lakehouse-consumer-1 running
localstack pms-engine-application-localstack-1 running
postgres pms-engine-application-postgres-1 running
zookeeper pms-engine-application-zookeeper-1 running
```

At that inspection, Docker reported:

```text
pms-engine-application-lakehouse-consumer-1 5.02% 352.5MiB / 768MiB
pms-engine-application-flink-taskmanager-1 105.35% 2.418GiB / 3GiB
```

The TaskManager was already using roughly 80% of its 3 GiB limit. This made a bounded run with a stop guardrail important.

## 4. State the measurement plan

Before starting the run, I told the user:

> “De acuerdo. La recomendación del ADR sigue siendo provisional. Voy a medir una ventana controlada con el simulador encendido, observando por separado cuánto produce Kafka, cuánto confirma el escritor de S3 y el uso de recursos. Si el consumo se acerca a los límites acordados, paro la carga.”

The run began at `2027-01-01T12:50:28Z`. At that time, Kafka log end and the active S3 consumer checkpoint were both at `190483`.

## 5. Watch Kafka growth and S3 checkpoint movement

The following values were captured during the bounded simulator run. Some are timestamped log/terminal observations; the timeline below collects them in order.

| Time UTC | Kafka log end | S3 checkpoint | What changed |
|---|---:|---:|---|
| 12:50:28 | 190483 | 190483 | Run baseline; no lag. |
| About 12:51:25 | 191323 | 190483 | Kafka +840 in about 57 sec, about 884/min. Checkpoint had not advanced yet. |
| 12:52:01 | — | 190603 | Consumer log reported a 120-record partial batch. |
| 12:52:28 | 192283 | 190603 | Kafka +960 since prior sample in about 63 sec, about 914/min. Consumer sample was ~373 MiB and ~2.66% CPU. |
| 12:53:11 | — | 191603 | Consumer log reported a 1,000-record batch. |
| 12:53:40 | 193363 | 191603 | Kafka +1,080 in about 72 sec, about 900/min; lag was 1,760. |
| About 12:54:21 | 193963 | 191603 | Simulator stopped at the memory guardrail. Total Kafka growth +3,480 in about 233 sec; lag was 2,360. TaskManager was around 2.406 GiB / 3 GiB (~80.2%). |

The producer estimate from the whole interval was:

```text
3480 records / 233 seconds * 60 ≈ 896 records/minute
```

This superseded the old 3,600/minute guess as the best observation for this run, but it remained a short bounded sample, not a sustained benchmark.

## 6. Stop production at the resource guardrail and watch the drain

At the stop sample, the S3 consumer was 2,360 records behind. The simulator was off, and the consumer continued processing:

| Time UTC | S3 checkpoint | Consumer observation |
|---|---:|---|
| About 12:54:21 | 191603 | Backlog at stop: 2,360 records. |
| 12:54:32 | 192603 | A 1,000-record batch was persisted. |
| 12:57:04 | 193603 | Another 1,000-record batch was persisted. |
| 12:58:28 | 193963 | Final 360-record batch persisted; caught up. |

The average catch-up rate after the simulator stopped was:

```text
2360 records / 247 seconds * 60 ≈ 573 records/minute
```

This is the average across the full observed drain interval. Batch commits were irregular, so it is not a clean isolated measurement of the writer's steady-state capacity.

## 7. Query the final offsets and confirm equality

I first queried Kafka using the wrong listener address from inside the container:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic price-decision-events.v1 --time -1
```

The result was repeated connection warnings, for example:

```text
WARN ... Connection to node -1 (localhost/127.0.0.1:9092) could not be established. Broker may not be available.
```

I checked the Compose configuration and found the internal listener was `kafka:29092`, then retried with that address:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka:29092 \
  --topic price-decision-events.v1 --time -1
```

Captured output:

```text
price-decision-events.v1:0:193963
```

I queried the PostgreSQL checkpoint:

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc \
  "select consumer_name||'|'||topic||'|'||partition_id||'|'||next_offset||'|'||updated_at
   from iceberg_catalog.price_history_offsets
   where topic='price-decision-events.v1';"
```

Captured output:

```text
pms-price-history-cold-v2|price-decision-events.v1|0|193963|2027-01-01 12:58:28.84592+00
pms-price-history|price-decision-events.v1|0|122858|2026-12-29 14:03:50.710705+00
```

The relevant active consumer row was `pms-price-history-cold-v2`; its checkpoint equaled Kafka partition 0 log end at `193963`. This confirmed the measured backlog had drained. The second row belonged to an older consumer identity and was not used for this run's catch-up calculation.

## 8. Inspect the final consumer log and resource sample

The command used to inspect recent persisted batches was:

```sh
docker logs --since 20m pms-engine-application-lakehouse-consumer-1 2>&1 \
  | rg 'History batch persisted' | tail -20
```

Captured final output:

```text
2027-01-01 12:57:04,572 INFO History batch persisted; records=1000 distinct_decisions=1000 next_offset=193603
2027-01-01 12:58:28,846 INFO History batch persisted; records=360 distinct_decisions=360 next_offset=193963
```

The earlier batch timestamps and offsets (12:52:01, 12:53:11, 12:54:32) are transcribed from the observations collected during the run, not from this final `tail` output.

Final resource command:

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
  pms-engine-application-lakehouse-consumer-1 \
  pms-engine-application-flink-taskmanager-1
```

Captured output:

```text
pms-engine-application-lakehouse-consumer-1 0.06% 349MiB / 768MiB
pms-engine-application-flink-taskmanager-1 105.40% 2.397GiB / 3GiB
```

The TaskManager CPU values were point-in-time samples around 105–118%; no sustained CPU threshold was established. The consumer's low final CPU sample does not identify the bottleneck by itself: waiting on object storage, Iceberg commit work, retry/backoff, and bursty activity still need instrumentation.

## 9. What the numbers say about retention

The old Kafka log-size sample was 134,928,553 bytes for 25,201 records (about 5.35 KB/record). The topic's configured byte cap was 2 GiB, leaving roughly 1.87 GiB at that historical snapshot. Combining that old size average with the new short-run rate gives an order-of-magnitude estimate:

```text
1.87 GiB remaining / (about 5.35 KB per record * about 896 records/minute)
≈ 6.5 hours
```

This is not a retention forecast: its size and production-rate inputs came from different snapshots, event size and compression vary, and Kafka deletes eligible segments rather than individual records. At lower volume, the 24-hour time limit may be reached first. Kafka retention is not aware of the S3 consumer checkpoint; if Kafka's earliest retained offset overtakes the checkpoint, the missing range cannot be recovered from that topic alone.

## 10. Decision reached after measurement

I reported the observed result to the user as follows:

> “La comprobación final confirma que S3 alcanzó el mismo offset que Kafka: `193963`; no queda retraso de este ensayo. La medición sí muestra una diferencia relevante: durante la generación observamos unos 896 eventos/min, y al apagarla el consumidor necesitó unos cuatro minutos para drenar 2.360 eventos. El loteo fue irregular, así que actualizaré el ADR como evidencia de una brecha observada, no como una capacidad estable garantizada.”

The resulting recommendation was:

1. Keep the existing one-partition topic for the first cut. Adding a partition would not move existing records out of partition 0, and the current consumer expects only partition 0.
2. Do not leave the current simulator cadence unattended until a longer test demonstrates that S3 persistence can keep pace with recovery headroom.
3. Instrument consumer commit duration and retries, then repeat a longer bounded run under the memory guardrail.
4. Keep producer pause/throttle as immediate backpressure. Treat more Kafka retention or disk as a larger recovery buffer, not a throughput fix.
5. Do not choose production hardware or partition count yet. If a repeatable writer deficit remains, compare tuning the existing writer with a versioned partitioned topic and migration/backfill plan.

This confirmed a short-run backlog increase and a successful drain. It did **not** establish stable long-run producer/sink capacity, the specific bottleneck, or the right production cluster size.

## 11. Documentation and verification

The evidence and provisional architecture recommendation were recorded in [ADR 0003](../adr/0003-kafka-history-backpressure-and-scaling.md). This file is the separate chronological investigation history requested for the project.

The Markdown was reviewed for structure and trailing whitespace. No application tests were run. The report remains uncommitted and has not been pushed.

## 12. Follow-up attempt: compare batch size 1,000 vs 2,000

The user asked whether a controlled test at batch size 2,000 would be useful and then authorized running and documenting it. I started with a read-only preflight, before changing configuration or generating new events.

I told the user:

> “Sí. Haré una comparación controlada y la dejaré en la misma bitácora: primero confirmaré que el consumidor está al día y que el stack está dentro de los límites; después probaré 1.000 y 2.000 con la misma carga acotada, observando offsets, tamaños reales de lote, tiempos y memoria. Si el consumidor se acerca al límite de memoria, paro la carga.”

### 12.1 Preflight at 13:18:22Z

Command:

```sh
date -u '+%Y-%m-%dT%H:%M:%SZ'
docker compose ps --format '{{.Service}} {{.Name}} {{.State}}'
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
  pms-engine-application-lakehouse-consumer-1 \
  pms-engine-application-flink-taskmanager-1
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka:29092 \
  --topic price-decision-events.v1 --time -1
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc \
  "select consumer_name||'|'||next_offset||'|'||updated_at
   from iceberg_catalog.price_history_offsets
   where consumer_name='pms-price-history-cold-v2'
     and topic='price-decision-events.v1' and partition_id=0;"
docker inspect pms-engine-application-lakehouse-consumer-1 | python3 -c \
  'import json,sys; o=json.load(sys.stdin)[0]; e=o["Config"].get("Env", []); print("env="+repr([x for x in e if x.startswith(("PMS_HISTORY_BATCH_SIZE=","PMS_HISTORY_FLUSH_SECONDS="))])); print("memory_limit_bytes="+str(o["HostConfig"].get("Memory",0)))'
```

Captured output:

```text
2027-01-01T13:18:22Z
api pms-engine-application-api-1 running
flink-jobmanager pms-engine-application-flink-jobmanager-1 running
flink-taskmanager pms-engine-application-flink-taskmanager-1 running
kafka pms-engine-application-kafka-1 running
lakehouse-consumer pms-engine-application-lakehouse-consumer-1 running
localstack pms-engine-application-localstack-1 running
postgres pms-engine-application-postgres-1 running
zookeeper pms-engine-application-zookeeper-1 running
pms-engine-application-lakehouse-consumer-1 0.07% 351.2MiB / 768MiB
pms-engine-application-flink-taskmanager-1 105.02% 2.408GiB / 3GiB
price-decision-events.v1:0:193963
pms-price-history-cold-v2|193963|2027-01-01 12:58:28.84592+00
env=['PMS_HISTORY_FLUSH_SECONDS=5']
memory_limit_bytes=805306368
```

Interpretation at this point:

- Kafka and the active S3 consumer checkpoint were both at `193963`; there was no existing backlog to use for a sink-only comparison.
- The active consumer had a 768 MiB memory limit and a 5-second flush interval.
- `PMS_HISTORY_BATCH_SIZE` was absent from the container environment, so the code's default of 1,000 was active.
- Flink TaskManager was already at `2.408 GiB / 3 GiB`, approximately 80.3%, before starting any new load. This was already at or slightly beyond the agreed 80% safety guardrail.

I told the user:

> “El preflight encuentra un problema antes de generar carga: el consumidor está al día, pero Flink ya ocupa 2,408 GiB de su límite de 3 GiB (≈80,3 %), justo por encima del umbral con el que acordamos parar. No voy a arrancar el simulador en ese estado. Voy a comprobar si es una lectura transitoria o estable; si persiste, documentaré el bloqueo y qué alternativa segura hace falta para medir 2.000.”

### 12.2 Confirm whether the resource reading was transient

I waited 15 seconds without generating load, then ran:

```sh
sleep 15 && date -u '+%Y-%m-%dT%H:%M:%SZ' && \
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
    pms-engine-application-lakehouse-consumer-1 \
    pms-engine-application-flink-taskmanager-1 && \
  docker logs --since 2m pms-engine-application-flink-taskmanager-1 2>&1 | tail -30
```

Captured output:

```text
2027-01-01T13:19:09Z
pms-engine-application-lakehouse-consumer-1 0.06% 351.2MiB / 768MiB
pms-engine-application-flink-taskmanager-1 107.47% 2.408GiB / 3GiB
```

The command returned no TaskManager log lines in the final `tail` output. The memory reading remained at 2.408 GiB and CPU was 107.47% at the second sample. The threshold condition was therefore still present; this was not a transient reading that fell under the agreed stop line.

I told the user:

> “La segunda muestra confirma que no era transitorio: a las 13:19:09Z Flink seguía en 2,408 GiB (80,3 %), y su CPU en torno a 107 %. Por seguridad no he lanzado la carga ni reiniciado el consumidor. Voy a dejar en la bitácora esta ejecución abortada antes de producir eventos, con los comandos y resultados; así queda claro que aún no tenemos una medición de lote 2.000.”

### 12.3 Result of this follow-up attempt

This attempt **did not run the 1,000-versus-2,000 comparison**. No producer was started, no batch-size setting was changed, and the lakehouse consumer was not restarted. The reason was the preflight memory guardrail, not an error in the S3 writer.

The new evidence is limited to current state: the consumer was caught up, its effective batch default was 1,000, its flush interval was 5 seconds, and Flink TaskManager remained at about 80.3% memory across two samples. These measurements do not show whether a 2,000-record batch is faster or whether it fits the consumer's memory limit.

To complete the comparison safely, the next run needs a preflight in which Flink is below the agreed memory threshold with headroom, plus enough comparable input to exercise full batches. The test should explicitly pass `PMS_HISTORY_BATCH_SIZE=1000` and `=2000` through the Compose overlay, keep the same 5-second flush interval, and record actual `records=` per commit, commit duration, Kafka-to-S3 lag, and consumer peak memory. If the simulator cannot be run safely at the current TaskManager memory baseline, use a separately controlled test workload that does not push this TaskManager further above the guardrail.

## 13. Follow-up question: can Kafka records be purged after the S3 write?

The user asked whether records already written to S3 could be purged from Kafka to make room for new messages. I checked the retained range and all consumer-group offsets. This was read-only; no Kafka records were deleted.

Command:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka:29092 \
  --topic price-decision-events.v1 --time -2
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka:29092 \
  --topic price-decision-events.v1 --time -1
docker exec pms-engine-application-kafka-1 \
  kafka-consumer-groups --bootstrap-server kafka:29092 \
  --all-groups --describe 2>&1 \
  | rg 'price-decision-events.v1|GROUP|Error|No active'
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc \
  "select consumer_name||'|'||topic||'|'||partition_id||'|'||next_offset||'|'||updated_at
   from iceberg_catalog.price_history_offsets
   where topic='price-decision-events.v1' order by consumer_name;"
```

Captured output:

```text
price-decision-events.v1:0:163122
price-decision-events.v1:0:193963
GROUP              TOPIC                        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
...
pms-ui-price-history-v1 price-decision-events.v1 0          163122          193963          30841           -               -               -
pms-price-history|price-decision-events.v1|0|122858|2026-12-29 14:03:50.710705+00
pms-price-history-cold-v2|price-decision-events.v1|0|193963|2027-01-01 12:58:28.84592+00
```

Interpretation: Kafka currently retains offsets `[163122, 193963)`. The S3 cold-history checkpoint is at the log end, but the UI projection consumer group `pms-ui-price-history-v1` is at `163122`, the current earliest retained offset, with lag `30841`. Its consumer ID is `-`, so no active member was reported in this query, but its stored group offset shows it still has a replay requirement. Manually purging the retained range now could prevent that projection from rebuilding. The legacy `pms-price-history` PostgreSQL row is also old, though this inspection did not establish whether any process still depends on it.

Conclusion: do not purge this topic based only on the S3 checkpoint. First determine whether the UI projection still needs to replay these events and either let it catch up, rebuild it from another authoritative source, or formally retire that consumer. Normal Kafka retention can continue to reclaim segments according to its configured time/size policy; manual deletion is not needed merely because the cold S3 writer has caught up.

## 14. Follow-up: how long to wait, and can only some messages be removed?

The user asked how long the UI projection would need and whether part of the Kafka log could be deleted. I rechecked the group and the stopped projector before answering.

Commands:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-consumer-groups --bootstrap-server kafka:29092 \
  --group pms-ui-price-history-v1 --describe
docker compose ps --format '{{.Service}} {{.Name}} {{.State}}'
docker ps -a --format '{{.Names}} {{.State}} {{.Status}}' \
  | rg 'price-history-projector|price-decision|lakehouse-consumer|flink-taskmanager'
docker inspect pms-engine-application-price-history-projector-1 \
  | python3 -c 'import json,sys; o=json.load(sys.stdin)[0]; s=o["State"]; print("exit_code="+str(s.get("ExitCode"))); print("oom_killed="+str(s.get("OOMKilled"))); print("finished_at="+str(s.get("FinishedAt"))); print("error="+str(s.get("Error")))'
docker logs --tail 60 pms-engine-application-price-history-projector-1 2>&1
```

Captured status:

```text
Consumer group 'pms-ui-price-history-v1' has no active members.
GROUP                   TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG    CONSUMER-ID  HOST  CLIENT-ID
pms-ui-price-history-v1 price-decision-events.v1 0          163122          193963          30841  -            -     -

pms-engine-application-price-history-projector-1 exited Exited (137) 44 hours ago
exit_code=137
oom_killed=False
finished_at=2026-12-30T17:56:03.886399261Z
error=
```

The tail of the projector log showed repeated one-record projections just before it stopped, for example:

```text
2026-12-30 17:55:52,312 INFO Projected 1 price decisions
2026-12-30 17:55:52,329 INFO Projected 1 price decisions
...
2026-12-30 17:55:53,520 INFO Projected 1 price decisions
```

Interpretation: waiting alone will not reduce the 30,841-event lag because there is no active group member and the projector container is stopped. Exit code 137 means the process received SIGKILL, but Docker reports `OOMKilled=False`; the evidence does not establish that memory caused this particular stop. The short final log tail is not enough to calculate a trustworthy catch-up time. Once the projector is running, its measured offset advancement over a few minutes can be used to estimate remaining time.

Kafka's delete-records operation removes a prefix of a partition up to a requested offset; it cannot safely remove an arbitrary selection of old messages while retaining the rest. The current UI group is already at the earliest retained offset `163122`, so there is no prefix left to delete without crossing that group's replay point. It may be possible to delete safely after the UI projection has caught up, or after the projection is rebuilt from an authoritative source and its old consumer group is retired. Neither condition is currently established.

No consumer was started and no Kafka records were deleted during this follow-up check.

### 14.1 Confirm whether Kafka is actually close to its disk limit

To distinguish consumer lag from broker disk pressure, I read the topic configuration and the broker's partition log size:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-topics --bootstrap-server kafka:29092 \
  --describe --topic price-decision-events.v1
docker exec pms-engine-application-kafka-1 \
  kafka-log-dirs --bootstrap-server kafka:29092 \
  --describe --topic-list price-decision-events.v1
```

Captured output:

```text
Topic: price-decision-events.v1  PartitionCount: 1  ReplicationFactor: 1
Configs: segment.bytes=67108864,retention.ms=86400000,retention.bytes=2147483648
partition: price-decision-events.v1-0  size: 164355449  offsetLag: 0
```

The current log was about 164.4 MB, roughly 7.7% of the 2 GiB per-partition byte cap, leaving approximately 1.85 GiB before that cap. This snapshot does not indicate an immediate byte-cap problem. Time retention remains 24 hours, and Kafka deletes eligible segments according to its configured policy. Therefore, a manual purge is not currently justified as a disk-space emergency.

## 15. Recover the UI projector and replay a fixed range with batch sizes 1,000 and 2,000

The user clarified that they may have stopped the UI projector and asked me to recover it, measure again, and continue the batch-size work. I kept the market simulator off. The UI projection recovery and the S3 writer comparison are recorded separately below.

### 15.1 Preflight and UI projector recovery

At `2027-01-01T13:46:33Z`, the read-only preflight found:

```text
Flink TaskManager: 105.74% CPU, 2.403 GiB / 3 GiB
UI projector: stopped, 0 MiB
S3 history consumer: 0.06% CPU, 120.6 MiB / 768 MiB
UI group: current offset 163122, log end 193963, lag 30841, no active member
Kafka earliest retained offset: 163122
Kafka log end offset: 193963
```

The container's previous exit was 137, but Docker had reported `OOMKilled=False`. The checkpoint and topic range were still valid. I restarted only the existing projector container; I did not start the market simulator:

```sh
docker start pms-engine-application-price-history-projector-1
sleep 5
date -u '+%Y-%m-%dT%H:%M:%SZ'
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
  pms-engine-application-flink-taskmanager-1 \
  pms-engine-application-price-history-projector-1 \
  pms-engine-application-postgres-1
docker logs --since 2m pms-engine-application-price-history-projector-1 2>&1 | tail -25
```

At `13:46:55Z`, the projector used `40.89 MiB / 256 MiB` and logged batches of 177–211 rows. A 10-second follow-up showed:

```text
2027-01-01T13:47:16Z
UI group current offset 193963, log end 193963, lag 0
Projector: 0.07% CPU, 38.05 MiB / 256 MiB
Flink TaskManager: 106.31% CPU, 2.405 GiB / 3 GiB
```

The UI projection caught up in less than a minute from the initial preflight and remained active. This resolves the immediate UI-group replay requirement for the retained Kafka range. The 30,841 events were projected into PostgreSQL; the S3 cold-history consumer was not reset or changed.

### 15.2 Prepare an isolated comparison without producing or purging Kafka messages

Both trials read the same retained prefix `[163122, 181122)`, exactly 18,000 records. Each wrote to its own temporary Iceberg table in the real S3 warehouse and used a separate PostgreSQL checkpoint name. The existing production cold-history table was not the write target, and Kafka received no new messages.

The `PMS_HISTORY_BATCH_SIZE` setting is read by the consumer but was not present in the running container environment. For these one-off processes I overrode it with `docker exec`; I also explicitly held `PMS_HISTORY_FLUSH_SECONDS=5` constant. New test consumers started at Kafka's current retained beginning with `PMS_HISTORY_ALLOW_RETAINED_START=true`.

### 15.3 Batch 1,000 reference replay

Start time and command:

```sh
date -u '+%Y-%m-%dT%H:%M:%SZ'
docker exec -d \
  -e PMS_HISTORY_BATCH_SIZE=1000 \
  -e PMS_HISTORY_FLUSH_SECONDS=5 \
  -e PMS_PRICE_HISTORY_CONSUMER=pms-batch-test-1000 \
  -e PMS_HISTORY_ALLOW_RETAINED_START=true \
  -e LAKEHOUSE_CONSUMER_ICEBERG_TABLE_NAME=price_decision_batch_1000_test \
  pms-engine-application-lakehouse-consumer-1 \
  sh -c '/app/.venv/bin/python /app/pms-history/kafka_consumer.py \
    >/tmp/pms-batch-1000.log 2>&1 & \
    echo $! >/tmp/pms-batch-1000.pid; wait'
```

Start timestamp and initial output:

```text
2027-01-01T13:49:29Z
2027-01-01 13:49:29,535 WARNING Starting new history consumer at retained Kafka offset 163122; earlier events need a source backfill
2027-01-01 13:49:35,679 INFO History consumer ready; topic=price-decision-events.v1 partition=0 next_offset=163122
```

During the replay I sampled the checkpoint and resources with:

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc \
  "select consumer_name||'|'||next_offset||'|'||updated_at
   from iceberg_catalog.price_history_offsets
   where consumer_name='pms-batch-test-1000'
     and topic='price-decision-events.v1' and partition_id=0;"
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
  pms-engine-application-lakehouse-consumer-1 \
  pms-engine-application-flink-taskmanager-1
```

Representative captured samples:

```text
13:49:50Z  pms-batch-test-1000|166122|2027-01-01 13:49:48.27402+00
13:49:50Z  history consumer 1.72% CPU, 352.2 MiB / 768 MiB
13:51:00Z  pms-batch-test-1000|174122|2027-01-01 13:50:54.05858+00
13:51:00Z  history consumer 44.94% CPU, 518 MiB / 768 MiB
13:51:36Z  pms-batch-test-1000|178122|2027-01-01 13:51:32.795612+00
13:51:36Z  history consumer 4.19% CPU, 553.7 MiB / 768 MiB
```

One in-container log-filter command was mistakenly issued with `rg`, which is not installed in the image:

```text
sh: 1: rg: not found
```

I used `grep` for subsequent log reads. The replay continued normally. The one-off worker was stopped by its PID file after reaching checkpoint `182122`:

```sh
docker exec pms-engine-application-lakehouse-consumer-1 \
  sh -c 'kill -TERM "$(cat /tmp/pms-batch-1000.pid)"'
```

Captured checkpoint and resource output at `13:52:25Z`:

```text
pms-batch-test-1000|182122|2027-01-01 13:52:19.806499+00
history consumer 0.07% CPU, 121 MiB / 768 MiB
Flink TaskManager 107.00% CPU, 2.404 GiB / 3 GiB
```

The worker advanced another 1,000 records while the stop command was being issued, so the final 1,000-batch run ended at `182122` (19,000 records from `163122`). The comparison below uses only the common 18,000-record prefix through `181122`.

The complete 1,000-batch log was read with:

```sh
docker exec pms-engine-application-lakehouse-consumer-1 \
  sh -c 'grep -E "History consumer ready|History batch persisted" /tmp/pms-batch-1000.log'
```

Its 18th batch committed offset `181122` at `13:52:09.311Z`; every batch in the common prefix logged `records=1000 distinct_decisions=1000`.

### 15.4 Batch 2,000 replay

The second worker used the same topic range, same flush interval, a distinct checkpoint name, and a distinct temporary table:

```sh
date -u '+%Y-%m-%dT%H:%M:%SZ'
docker exec -d \
  -e PMS_HISTORY_BATCH_SIZE=2000 \
  -e PMS_HISTORY_FLUSH_SECONDS=5 \
  -e PMS_PRICE_HISTORY_CONSUMER=pms-batch-test-2000 \
  -e PMS_HISTORY_ALLOW_RETAINED_START=true \
  -e LAKEHOUSE_CONSUMER_ICEBERG_TABLE_NAME=price_decision_batch_2000_test \
  pms-engine-application-lakehouse-consumer-1 \
  sh -c '/app/.venv/bin/python /app/pms-history/kafka_consumer.py \
    >/tmp/pms-batch-2000.log 2>&1 & \
    echo $! >/tmp/pms-batch-2000.pid; wait'
```

Captured start and readiness:

```text
2027-01-01T13:52:56Z
2027-01-01 13:52:57,293 WARNING Starting new history consumer at retained Kafka offset 163122; earlier events need a source backfill
2027-01-01 13:53:01,353 INFO History consumer ready; topic=price-decision-events.v1 partition=0 next_offset=163122
```

Early progress and resources:

```text
13:53:27Z pms-batch-test-2000|171122|2027-01-01 13:53:23.220089+00
history consumer 2.59% CPU, 496.8 MiB / 768 MiB
```

The logs at that point showed four complete batches of 2,000. Their commit timestamps were `13:53:05.249`, `13:53:09.841`, `13:53:15.001`, and `13:53:23.220`.

Later sample:

```text
13:53:55Z pms-batch-test-2000|177122|2027-01-01 13:53:45.238007+00
history consumer 30.80% CPU, 599.1 MiB / 768 MiB
```

At `13:54:14Z`, the worker had committed offset `181122`; the container sample was `650 MiB / 768 MiB` (84.6%), above the 80% stop threshold:

```text
2027-01-01T13:54:14Z
pms-batch-test-2000|181122|2027-01-01 13:54:04.895605+00
history consumer 0.66% CPU, 650 MiB / 768 MiB
Flink TaskManager 105.30% CPU, 2.408 GiB / 3 GiB
```

I issued a targeted stop for only the temporary worker:

```sh
docker exec pms-engine-application-lakehouse-consumer-1 \
  sh -c 'kill -TERM "$(cat /tmp/pms-batch-2000.pid)"'
```

The process committed three more batches before the stop took effect. The final captured state at `13:54:45Z` was:

```text
pms-batch-test-1000|182122|2027-01-01 13:52:19.806499+00
pms-batch-test-2000|187122|2027-01-01 13:54:40.863442+00
history consumer 0.09% CPU, 121.6 MiB / 768 MiB
Flink TaskManager 106.20% CPU, 2.41 GiB / 3 GiB
UI projector 0.16% CPU, 38.06 MiB / 256 MiB
```

The batch-2,000 log showed full batches at offsets `165122`, `167122`, `169122`, `171122`, `173122`, `175122`, `177122`, `179122`, `181122`, `183122`, `185122`, and `187122`. The last batch logged `records=2000 distinct_decisions=1999`; the difference indicates one repeated `decision_id` in that batch, which the writer deduplicated inside the batch.

### 15.5 Verify the two temporary Iceberg tables

The first verification command omitted the directory containing `run_postgres_catalog.py` and failed:

```text
ModuleNotFoundError: No module named 'run_postgres_catalog'
```

I retried after adding `/app/pms-history` to `sys.path`:

```sh
docker exec pms-engine-application-lakehouse-consumer-1 \
  /app/.venv/bin/python -c 'import os,sys; sys.path.insert(0,"/app/pms-history");
from lakehouse_consumer.settings import ConsumerSettings;
from run_postgres_catalog import postgres_catalog;
c=None
for name in ("price_decision_batch_1000_test", "price_decision_batch_2000_test"):
 os.environ["LAKEHOUSE_CONSUMER_ICEBERG_TABLE_NAME"]=name
 s=ConsumerSettings()
 if c is None: c=postgres_catalog(s)
 t=c.load_table(s.iceberg_identifier)
 print(f"{name}|rows={t.scan().to_arrow().num_rows}")'
```

Captured output:

```text
UserWarning: Falling back to pure Python Avro decoder, missing Cython implementation
price_decision_batch_1000_test|rows=19000
price_decision_batch_2000_test|rows=23999
```

The first attempt to count S3 objects had a Python f-string quoting error and did not execute a delete. The corrected read-only listing reported:

```text
price_decision_batch_1000_test|objects=77|bytes=3074081
price_decision_batch_2000_test|objects=50|bytes=3157937
```

The tables are in the real approved bucket under only these two exact prefixes:

```text
s3://pms-demo-history-20261228105830889900000001/warehouse/price_decision_batch_1000_test/
s3://pms-demo-history-20261228105830889900000001/warehouse/price_decision_batch_2000_test/
```

I checked bucket versioning before considering cleanup. AWS denied `s3:GetBucketVersioning` for the writer role. I did not delete either temporary table or its objects because I could not verify whether a simple object delete would leave versioned object data behind. They occupy about 6.2 MB total and remain clearly named as test tables.

### 15.6 Comparison and limits of the result

For a fair comparison, use the common prefix from offset `163122` through `181122`, 18,000 records. Both runs started at `13:49:35.679Z` and `13:53:01.353Z` respectively, and both reached this common checkpoint.

| Batch size | Time from consumer ready to offset `181122` | Records/s over the common 18,000 | Approx. records/min |
|---:|---:|---:|---:|
| 1,000 | 153.632 s | 117.2 | 7,030 |
| 2,000 | 63.542 s | 283.3 | 16,997 |

The 2,000 run was about **2.42× faster** for that same replay prefix in this local measurement. This is evidence that larger batches can improve the observed drain rate for this workload; it is not a production-capacity guarantee. The 2,000 run crossed the chosen consumer-memory threshold at 650 MiB / 768 MiB, whereas the highest recorded 1,000-run sample was 553.7 MiB / 768 MiB. The 1,000 value is a highest observed sample, not a measured peak; its full peak was not recorded. The 2,000 consumer was stopped before it reached OOM, and the container returned to its normal ~122 MiB baseline.

The production consumer remains at its default 1,000 because `PMS_HISTORY_BATCH_SIZE` was overridden only for these temporary processes. The UI projection is caught up at `193963`, the cold S3 production checkpoint remains at `193963`, and Kafka was not purged. The test only replayed data retained in Kafka; the startup warning confirms records before offset `163122` were not available to these new test consumers.

### 15.7 Final process and repository check

At `2027-01-01T14:01:08Z`, the final offset/environment inspection showed:

```text
pms-ui-price-history-v1 current offset 193963, log end 193963, lag 0
pms-batch-test-1000 checkpoint 182122
pms-batch-test-2000 checkpoint 187122
pms-price-history-cold-v2 checkpoint 193963
PMS_HISTORY_BATCH_SIZE in production container: absent (code default remains 1000)
```

The container did not include `ps`, so the first process-check pipeline returned `sh: 1: ps: not found`. I used Docker's process listing instead:

```sh
docker top pms-engine-application-lakehouse-consumer-1
```

Captured output showed only the normal production worker process:

```text
root 52478 52455 0 13:35 ? 00:00:02 /app/.venv/bin/python /app/pms-history/kafka_consumer.py
```

Final resource sample:

```text
pms-engine-application-lakehouse-consumer-1 0.07% 121.6MiB / 768MiB
pms-engine-application-price-history-projector-1 0.07% 38.06MiB / 256MiB
pms-engine-application-flink-taskmanager-1 106.33% 2.41GiB / 3GiB
```

The report contained 724 lines and no trailing whitespace at this check. No code or Compose setting was changed; the production batch size remains 1,000. The two test tables remain in S3 because the role could not read bucket versioning state, so I did not perform a potentially incomplete cleanup.

## 16. Replace direct Iceberg writes with S3 Bronze and run batch 1,500

The user accepted a Bronze-first design: land Kafka records in S3 without Iceberg, omit the hour from the path, add `_loaded_at` and `resource_name` audit fields, test a 1,500-record batch, and commit/push the work.

I told the user:

> “Voy a implementar Bronze como escritura append-only de objetos JSONL comprimidos, sin hora en el prefijo, con `_loaded_at` y `resource_name` en cada registro. Primero revisaré la estructura y el estado Git para aislar mis cambios; después haré un consumidor de Kafka con checkpoint seguro en PostgreSQL, probaré el replay con lote 1.500 y revisaré el diff antes del commit y push.”

### 16.1 Implementation

The implementation adds `infra/history/bronze_consumer.py` and extracts shared PostgreSQL/Kafka offset handling into `infra/history/history_checkpoint.py`; the old Iceberg consumer imports the shared checkpoint functions. The AWS Compose overlay now runs the Bronze consumer with `PMS_HISTORY_BATCH_SIZE=1500` by default, a five-second flush interval, and prefix `warehouse/bronze/price-decisions`. The launcher accepts `--batch-size` and defaults to the new Bronze consumer name. The renewal script reads the active consumer name and batch size from the running container so credential renewal preserves the Bronze configuration.

Each JSONL object is gzip-compressed and written before the PostgreSQL offset advances. Each line contains the original Kafka value (UTF-8 text or base64), `_loaded_at`, `resource_name` (the Kafka topic), and Kafka topic/partition/offset/timestamp fields. The date prefix uses the Kafka record timestamp in UTC; a missing timestamp falls back to the batch load date. The object key includes partition and offset bounds. No hour directory is used.

### 16.2 Static/configuration checks and test-review result

`python3 -m py_compile ...` could not write a `.pyc` under `infra/history/__pycache__` and returned `Operation not permitted`. I then used Python's built-in `compile()` without writing bytecode; it reported syntax success for the changed/new Python files:

```text
syntax-ok infra/history/history_checkpoint.py
syntax-ok infra/history/kafka_consumer.py
syntax-ok infra/history/bronze_consumer.py
syntax-ok scripts/start_aws_history.py
syntax-ok scripts/renew_aws_history.py
syntax-ok tests/test_bronze_consumer.py
```

Compose configuration was rendered with non-secret placeholder values and the selected service fields were read:

```text
command=/app/.venv/bin/python /app/pms-history/bronze_consumer.py
batch=1500
bronze_prefix=warehouse/bronze/price-decisions
bronze_bucket=validation-bucket
mem_limit=805306368
```

The host attempt `python3 tests/test_bronze_consumer.py` stopped at import because the host Python environment does not have `boto3` installed:

```text
ModuleNotFoundError: No module named 'boto3'
```

An attempt to run that standalone unit test inside Docker was rejected by the automatic approval review because the user had authorized the batch-1,500 integration run, not an additional unit-test run. I did not retry that unit test through another route. The live S3 integration replay below is the requested test; the unit test file remains unexecuted.

### 16.3 Activate the Bronze consumer and replay the retained Kafka range

The UI projection was already caught up at Kafka log end. I started only the history service through the existing credential launcher, using a fresh scoped role session and the new Bronze consumer checkpoint:

```sh
PMS_ICEBERG_CATALOG_URL='postgresql+psycopg://pms:local-demo-only@postgres:5432/pms?options=-csearch_path%3Diceberg_catalog' \
python3 scripts/start_aws_history.py --profile personal \
  --bucket pms-demo-history-20261228105830889900000001 \
  --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer \
  --skip-build --consumer-name pms-price-history-bronze-v1 \
  --batch-size 1500 --allow-retained-start
```

The launcher ran the Kafka/PostgreSQL readiness check and returned:

```text
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=163122
Starting history consumer with temporary credentials expiring at 2027-01-01T15:33:43+00:00
Container pms-engine-application-lakehouse-consumer-1 Recreated
Container pms-engine-application-lakehouse-consumer-1 Started
```

Compose warned about unrelated orphaned market simulator/payment replay containers; no orphan cleanup was requested or performed. The simulator remained off. The recreated history container was the only service changed.

The worker reported:

```text
2027-01-01 14:33:54,354 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=163122 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions
```

Representative batch output during the run:

```text
2027-01-01 14:33:55,450 INFO Bronze batch persisted; records=1500 objects=1 compressed_bytes=286885 next_offset=164622 write_ms=652
2027-01-01 14:33:56,227 INFO Bronze batch persisted; records=1500 objects=1 compressed_bytes=297548 next_offset=166122 write_ms=297
2027-01-01 14:33:57,136 INFO Bronze batch persisted; records=1500 objects=1 compressed_bytes=328903 next_offset=167622 write_ms=388
2027-01-01 14:34:07,852 INFO Bronze batch persisted; records=1500 objects=2 compressed_bytes=353315 next_offset=185622 write_ms=409
2027-01-01 14:34:11,883 INFO Bronze batch persisted; records=1500 objects=1 compressed_bytes=337369 next_offset=193122 write_ms=309
2027-01-01 14:34:17,358 INFO Bronze batch persisted; records=841 objects=1 compressed_bytes=169619 next_offset=193963 write_ms=187
```

At completion:

```text
Kafka price-decision-events.v1 partition 0 log end: 193963
PostgreSQL pms-price-history-bronze-v1 next_offset: 193963
UI projection pms-ui-price-history-v1 current offset: 193963, log end: 193963, lag: 0
History consumer: 0.06% CPU, 96.66 MiB / 768 MiB
UI projector: 0.15% CPU, 38.07 MiB / 256 MiB
Flink TaskManager: 106.06% CPU, 2.408 GiB / 3 GiB
```

The worker processed the retained range `[163122, 193963)`: 30,841 events. From its ready log at `14:33:54.354Z` to its final checkpoint at `14:34:17.358Z`, the replay took 23.004 seconds, approximately 1,341 records/second for this backlog replay. Logged S3 write time ranged from 187 to 652 ms. This is a local replay sample, not a sustained producer benchmark.

### 16.4 Read back Bronze objects and verify audit fields

The S3 verification listed the exact Bronze prefix, downloaded/decompressed its objects, and counted the offsets:

```text
objects=22|compressed_bytes=6994364|rows=30841|unique_offsets=30841|first_offset=163122|last_offset=193962|hour_paths=0
sample_key=warehouse/bronze/price-decisions/ingest_date=2026-12-31/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=163122_offset_end_exclusive=164622.jsonl.gz
audit_fields={"_loaded_at":"2027-01-01T14:33:54.797560Z","kafka_offset":163122,"kafka_partition":0,"kafka_timestamp_ms":1798740568219,"kafka_topic":"price-decision-events.v1","payload_encoding":"utf-8","resource_name":"price-decision-events.v1"}
```

All 30,841 expected Kafka offsets were unique in the Bronze files. `_loaded_at` and `resource_name` were present. There is no `hour=` path component. The prefix contains about 6.99 MB of compressed objects.

The local history image was reused with `--skip-build` to avoid an unnecessary image build while Flink was near its 3-GiB memory guardrail. The image had boto3 1.45.8; the Dockerfile now explicitly pins the direct dependency to the project version `boto3==1.38.23` for a future image build. The running code was bind-mounted from the repository. The image build itself remains unverified.

The old Iceberg table and its historical data were left intact. New events now go to Bronze; the downstream Bronze-to-Iceberg pipeline is not implemented yet. Kafka was not purged. The earlier temporary Iceberg batch-test tables also remain because the role could not read S3 bucket versioning state, so cleanup was not attempted.

## 17. Preflight for a Bronze batch-size 2,000 comparison (2027-01-01)

The requested comparison was to replay equivalent Kafka input through Bronze with batch size 2,000, isolate its S3 prefix, and observe memory before deciding whether it improves on 1,500. No 2,000-batch worker was started during this preflight.

### 17.1 Initial Docker status read

Command:

```sh
docker ps --format '{{.Names}}\t{{.Status}}' && docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' && git status --short --branch
```

Result without elevated Docker socket access:

```text
permission denied while trying to connect to the Docker API at unix:///Users/morad/.docker/run/docker.sock
```

The chained command stopped at `docker ps`; neither stats nor Git status ran in this attempt.

### 17.2 Read-only Docker status with elevated access

The same read-only status command was retried with Docker access. Relevant output:

```text
pms-engine-application-lakehouse-consumer-1    Up 13 minutes
pms-engine-application-flink-taskmanager-1     Up 4 hours
pms-engine-application-flink-jobmanager-1      Up 4 hours (healthy)
pms-engine-application-kafka-1                 Up 4 hours (healthy)
pms-engine-application-postgres-1              Up 4 hours (healthy)
pms-engine-application-price-history-projector-1 Up 2 hours

pms-engine-application-lakehouse-consumer-1      60.14MiB / 768MiB  0.12%
pms-engine-application-flink-taskmanager-1       2.441GiB / 3GiB    104.76%
pms-engine-application-flink-jobmanager-1        1.069GiB / 3GiB    0.30%
pms-engine-application-localstack-1               642.6MiB / 3GiB     0.09%
pms-engine-application-kafka-1                    500.2MiB / 7.75GiB  0.45%
pms-engine-application-price-history-projector-1  38.09MiB / 256MiB   127.39%

## main...origin/main
```

The rest of the output listed pre-existing unstaged modifications in Compose, architecture/runbook docs, scripts, and untracked `compose.kinesis.yml`, ADR 0003, and `infra/localstack/`. They were not changed by this measurement.

### 17.3 Second sample 15 seconds later

Command:

```sh
sleep 15; docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1 pms-engine-application-price-history-projector-1
```

Result:

```text
pms-engine-application-flink-taskmanager-1       2.441GiB / 3GiB  104.96%
pms-engine-application-lakehouse-consumer-1      60.14MiB / 768MiB 0.07%
pms-engine-application-price-history-projector-1 38.33MiB / 256MiB 127.28%
```

The Flink TaskManager remained at about 81.4% of its 3-GiB limit and around 105% CPU in both samples. This is a busy baseline and exceeds the earlier 80% memory guardrail. The Bronze consumer itself was idle and near 60 MiB, but that does not make a replay safe while the shared Flink service is already near its memory limit.

### 17.4 Consumer log check

Command:

```sh
docker logs --tail 25 pms-engine-application-lakehouse-consumer-1 2>&1
```

Relevant result:

```text
2027-01-01 15:14:22,510 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=193963 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions
2027-01-01 15:23:11,615 WARNING ... timed out after 15000.0 ms. Closing connection.
2027-01-01 15:23:11,615 ERROR ... RequestTimedOutError: Request timed out after 15000.0 ms
2027-01-01 15:23:11,617 INFO ... connecting to kafka:29092
```

The active 1,500 consumer was at checkpoint 193963 when it started. Its recent log also shows a Kafka request timeout and reconnect attempt. This needs to settle before treating the environment as ready for a throughput comparison.

### 17.5 Decision for this attempt

The 2,000-batch Bronze replay was **not started**. No test-prefix objects or checkpoints were created by this attempt. Reason: the baseline TaskManager stayed above the 80% memory guardrail in two samples, and the active consumer log showed a Kafka timeout/reconnect. Running a replay now would confound the measurement and add pressure to an already busy shared environment.

Next safe measurement requires a quiet/stable preflight first: TaskManager memory below the agreed guardrail, no sustained CPU saturation, and the Kafka consumer connection healthy. Then replay the same retained offset range with a separate checkpoint identity and a separate S3 benchmark prefix, sampling container memory throughout. Compare the resulting 2,000-batch rate and peak memory with 1,500. If the throughput gain is not material, retain 1,500.

## 18. Follow-up diagnosis for the high-resource baseline

The user asked how to stabilize the environment before the batch-2,000 comparison. I inspected logs and Flink job state in read-only mode; no job or container was stopped or restarted.

### 18.1 Flink and Kafka log inspection

Command:

```sh
docker logs --tail 60 pms-engine-application-flink-taskmanager-1 2>&1
docker logs --tail 60 pms-engine-application-flink-jobmanager-1 2>&1
docker logs --tail 50 pms-engine-application-kafka-1 2>&1
```

Relevant observations from the output:

```text
TaskManager consumers include pms-price-rebuild-live-v4 and pms-market-rebuild-1.
At 15:07:05 both groups logged fetch-request timeouts/disconnects; a PythonWorker then reconnected to kafka:29092.
At 15:23:11 Flink again logged consumer request timeouts/disconnects.
JobManager continued triggering and completing checkpoints for the active jobs; examples at 15:29:18 completed in 22-25 ms.
Kafka broker logs showed normal controller checks and a UI projector group heartbeat expiration/rebalance at 14:55:17.
```

This points to two active streaming jobs plus Kafka client timeouts. The log excerpt does not prove that the timeout caused the TaskManager CPU level; they may be concurrent symptoms. It does show the system is not in a clean, quiet state for a controlled comparison.

### 18.2 Flink job overview

Command:

```sh
docker exec pms-engine-application-flink-jobmanager-1 /bin/sh -lc 'wget -qO- http://localhost:8081/jobs/overview || curl -fsS http://localhost:8081/jobs/overview'
```

Result:

```json
{"jobs":[
 {"jid":"fdae8ce0fde689185a499495cad89caa","name":"market-pulse-job","state":"RUNNING","tasks":{"running":7,"total":7}},
 {"jid":"cbee082aa4577a4fee4058f8149e9356","name":"pms-price-engine","state":"RUNNING","tasks":{"running":17,"total":17}}
]}
```

The host-side request to `http://localhost:8081/jobs/overview` failed with `curl: (7) Failed to connect`; port 8081 is not published to the host. The request from inside JobManager succeeded.

### 18.3 Vertex-list attempt

Command:

```sh
docker exec pms-engine-application-flink-jobmanager-1 /bin/sh -lc 'for id in fdae8ce0fde689185a499495cad89caa cbee082aa4577a4fee4058f8149e9356; do echo JOB=$id; wget -qO- http://localhost:8081/jobs/$id/vertices; done'
```

Result:

```text
JOB=fdae8ce0fde689185a499495cad89caa
JOB=cbee082aa4577a4fee4058f8149e9356
```

No vertex detail was returned by this command, so no per-operator hot spot is confirmed from this attempt.

### 18.4 Stabilization plan

Observed facts: both Flink streaming jobs are RUNNING; TaskManager memory is persistently about 2.441 GiB of 3 GiB; CPU is about 105%; the Bronze consumer is at its end checkpoint and uses about 60 MiB; Kafka clients have logged request timeouts. The immediate safe plan is:

1. Do not start the 2,000-batch replay while this baseline persists.
2. In a short measurement window, pause the synthetic market/load source first, if it is active, and verify that no new test events are being produced. Do not purge Kafka or alter its retention.
3. If TaskManager remains above 80% memory or CPU remains saturated, pause the two Flink jobs (`market-pulse-job` and `pms-price-engine`) for the isolated S3 sink benchmark. This temporarily stops live price/market processing; resume them after the benchmark. This step has not been performed.
4. Wait for Kafka clients to reconnect and take at least three resource samples, spaced 30 seconds apart. Require TaskManager memory below 80% of its 3-GiB limit, no rising memory trend, and no new request-timeout/reconnect messages.
5. Run the fixed-offset replay with batch 2,000, a separate PostgreSQL checkpoint identity, and a separate S3 benchmark prefix. Sample consumer and TaskManager memory at 5-10 second intervals, capture start/end offsets and elapsed time, and stop if TaskManager crosses 80% or the consumer exceeds its 768-MiB limit.
6. Resume the Flink jobs and confirm their states, price updates, Kafka lag, and resource levels.

Pausing the Flink jobs is proposed only for an isolated sink-capacity comparison. It would not measure producer-versus-consumer behavior under simultaneous live production. A separate sustained-load test should follow after this sink benchmark, with a deliberately bounded producer rate and explicit Kafka disk/lag guardrails.

## 19. Controlled Bronze sink replay with batch size 2,000

The user approved stabilizing Flink and measuring the S3 sink. The replay used a separate checkpoint identity and S3 prefix; production Bronze objects and checkpoint were not overwritten. The range was the same retained Kafka range as the prior 1,500 replay: `[163122, 193963)`.

### 19.1 Pause Flink jobs with savepoints

The two running jobs were drained and stopped through Flink's stop-with-savepoint CLI. Commands and results:

```sh
docker exec pms-engine-application-flink-jobmanager-1 /opt/flink/bin/flink stop -d -p file:///checkpoints/benchmark-maintenance-20270101 fdae8ce0fde689185a499495cad89caa -m flink-jobmanager:8081
```

```text
Draining job "fdae8ce0fde689185a499495cad89caa" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job fdae8ce0fde689185a499495cad89caa.
Savepoint completed. Path: file:/checkpoints/benchmark-maintenance-20270101/savepoint-fdae8c-509d054a873b
```

```sh
docker exec pms-engine-application-flink-jobmanager-1 /opt/flink/bin/flink stop -d -p file:///checkpoints/benchmark-maintenance-20270101 cbee082aa4577a4fee4058f8149e9356 -m flink-jobmanager:8081
```

```text
Draining job "cbee082aa4577a4fee4058f8149e9356" with a CANONICAL savepoint.
Triggering stop-with-savepoint for job cbee082aa4577a4fee4058f8149e9356.
Savepoint completed. Path: file:/checkpoints/benchmark-maintenance-20270101/savepoint-cbee08-0a087015a2b4
```

Thirty seconds later, the Flink overview showed both original jobs `FINISHED`, with zero running tasks. Resource sample:

```text
flink-taskmanager   1.71GiB / 3GiB   0.21%
lakehouse-consumer  60.73MiB / 768MiB 0.06%
price-history-projector 38.08MiB / 256MiB 126.91%
```

Two more samples, each 30 seconds apart:

```text
sample 2: flink-taskmanager 1.706GiB / 3GiB 0.27%; lakehouse-consumer 60.72MiB / 768MiB 0.08%; projector 38.08MiB / 256MiB 125.35%
sample 3: flink-taskmanager 1.706GiB / 3GiB 0.27%; lakehouse-consumer 60.72MiB / 768MiB 0.07%; projector 38.08MiB / 256MiB 125.79%
```

The previous TaskManager memory baseline of 2.441 GiB and ~105% CPU fell to 1.706 GiB and under 0.3% CPU after the jobs were drained. The history consumer log showed no output during the recent-log check, so there were no recent request-timeout entries in that check.

### 19.2 Benchmark readiness

Command:

```sh
docker exec pms-engine-application-lakehouse-consumer-1 /bin/sh -lc 'printf "credential_expiration="; printenv PMS_HISTORY_CREDENTIAL_EXPIRATION; printf "consumer="; printenv PMS_PRICE_HISTORY_CONSUMER'
```

Result:

```text
credential_expiration=2027-01-01T16:14:11+00:00
consumer=pms-price-history-bronze-v1
```

The isolated 2,000-batch Kafka/PostgreSQL readiness check was:

```sh
docker exec \
  -e PMS_PRICE_HISTORY_CONSUMER=pms-price-history-bronze-bench-2000 \
  -e PMS_HISTORY_BATCH_SIZE=2000 \
  -e PMS_HISTORY_BRONZE_PREFIX=warehouse/benchmark/bronze-batch-2000-20270101 \
  -e PMS_HISTORY_ALLOW_RETAINED_START=true \
  pms-engine-application-lakehouse-consumer-1 \
  /app/.venv/bin/python /app/pms-history/bronze_consumer.py --check
```

Result:

```text
Starting new history consumer at retained Kafka offset 163122; earlier events need a source backfill
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=163122
```

The warning is expected for a new benchmark identity: the topic retains from 163122, not offset zero. The test only replays the retained interval; no claim is made about events before the retained beginning.

### 19.3 Start and observe the 2,000-batch replay

Command:

```sh
docker exec -it \
  -e PMS_PRICE_HISTORY_CONSUMER=pms-price-history-bronze-bench-2000 \
  -e PMS_HISTORY_BATCH_SIZE=2000 \
  -e PMS_HISTORY_BRONZE_PREFIX=warehouse/benchmark/bronze-batch-2000-20270101 \
  -e PMS_HISTORY_ALLOW_RETAINED_START=true \
  pms-engine-application-lakehouse-consumer-1 \
  /app/.venv/bin/python /app/pms-history/bronze_consumer.py
```

Ready log:

```text
2027-01-01 15:36:29,459 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=163122 batch_size=2000 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/benchmark/bronze-batch-2000-20270101
```

Batch logs:

```text
2027-01-01 15:36:31,115 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=382662 next_offset=165122 write_ms=736
2027-01-01 15:36:32,558 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=412365 next_offset=167122 write_ms=404
2027-01-01 15:36:33,944 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=470418 next_offset=169122 write_ms=322
2027-01-01 15:36:35,381 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=473693 next_offset=171122 write_ms=298
2027-01-01 15:36:36,830 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=471573 next_offset=173122 write_ms=370
2027-01-01 15:36:38,252 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=472802 next_offset=175122 write_ms=287
2027-01-01 15:36:39,630 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=471775 next_offset=177122 write_ms=286
2027-01-01 15:36:41,032 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=472740 next_offset=179122 write_ms=312
2027-01-01 15:36:42,565 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=472180 next_offset=181122 write_ms=379
2027-01-01 15:36:43,924 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=471522 next_offset=183122 write_ms=287
2027-01-01 15:36:45,375 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=473529 next_offset=185122 write_ms=300
2027-01-01 15:36:46,883 INFO Bronze batch persisted; records=2000 objects=2 compressed_bytes=439441 next_offset=187122 write_ms=480
2027-01-01 15:36:48,209 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=416191 next_offset=189122 write_ms=350
2027-01-01 15:36:49,609 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=463206 next_offset=191122 write_ms=349
2027-01-01 15:36:50,985 INFO Bronze batch persisted; records=2000 objects=1 compressed_bytes=453868 next_offset=193122 write_ms=318
2027-01-01 15:36:56,697 INFO Bronze batch persisted; records=841 objects=1 compressed_bytes=169609 next_offset=193963 write_ms=264
```

From ready at 15:36:29.459 to final checkpoint at 15:36:56.697, the replay took 27.238 seconds for 30,841 records, about 1,132 records/second. Logged S3 write duration ranged from 264 to 736 ms. One full batch crossed a Kafka timestamp date boundary, so it wrote two objects.

A live resource sample during this replay was:

```text
flink-taskmanager   1.706GiB / 3GiB   0.75%
lakehouse-consumer  162.7MiB / 768MiB 69.30%
price-history-projector 38.08MiB / 256MiB 126.28%
```

The 162.7-MiB observation is one sample during the replay, not a continuous peak measurement. It is about 21.2% of the consumer's 768-MiB container limit. The benchmark process was then interrupted while idle in `consumer.poll()` after it had already persisted and checkpointed the full retained range; the temporary process exited 130 on Ctrl-C. The production Bronze consumer remained running.

### 19.4 Read back objects and checkpoint

The first verification command failed before touching S3 because running Python on stdin did not add `/app/pms-history` to `sys.path`:

```text
ModuleNotFoundError: No module named 'history_checkpoint'
```

The read-only verification was rerun after adding that path. Result:

```text
objects=17|compressed_bytes=6987574|rows=30841|unique_offsets=30841|first_offset=163122|last_offset=193962|hour_paths=0|audit_fields=True
checkpoint=193963
```

All replayed offsets are unique; `_loaded_at` and `resource_name` are present. The benchmark objects are under `warehouse/benchmark/bronze-batch-2000-20270101/`, separate from the production Bronze prefix.

### 19.5 Restore Flink jobs and verify

The first restore command omitted the Compose overlay that defines Kafka and failed without changing containers:

```text
docker compose -f compose.yml -f compose.engine.yml --profile engine run --rm --no-deps ... flink-submit
service "flink-jobmanager" depends on undefined service "kafka": invalid compose project
```

The corrected command included the CDC overlay and restored each job from its own savepoint:

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  --profile cdc --profile engine run --rm --no-deps \
  -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/benchmark-maintenance-20270101/savepoint-cbee08-0a087015a2b4 \
  -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/benchmark-maintenance-20270101/savepoint-fdae8c-509d054a873b \
  flink-submit
```

Flink reported these new job IDs:

```text
pms-price-engine: 2b3ed40c180b29bc487b9d0f3d3a8fd5
market-pulse-job: 1f7bca7584817703f5e53868d1e5f32a
```

The first post-restore sample showed both jobs `RUNNING` (17/17 and 7/7 tasks), TaskManager 2.305 GiB / 3 GiB and 5.40% CPU. Thirty seconds later both remained `RUNNING`; resource sample:

```text
flink-taskmanager   2.291GiB / 3GiB   2.13%
lakehouse-consumer  60.86MiB / 768MiB 0.07%
price-history-projector 38.08MiB / 256MiB 127.63%
```

The recent-log filter for Kafka timeout strings returned no lines after restoration. The TaskManager remains below the 80% memory guardrail in these post-restore samples, though it is close at about 76-77%.

### 19.6 Comparison and conclusion

The 1,500 and 2,000 replays both covered the same 30,841 retained records, but they were not run under identical system conditions: the 1,500 run had both Flink jobs active; the 2,000 run was isolated after saving/stopping those jobs. Therefore this is directional evidence, not a perfectly controlled A/B test.

| Bronze batch | Duration | Approx. rate | S3 objects | Compressed bytes | Memory observation |
| --- | ---: | ---: | ---: | ---: | --- |
| 1,500 | 23.004 s | 1,341 records/s | 22 | 6,994,364 | 96.66 MiB at completion; no continuous peak sample |
| 2,000 | 27.238 s | 1,132 records/s | 17 | 6,987,574 | 162.7 MiB in one in-flight sample; no continuous peak sample |

The 2,000-batch replay did **not** show a material throughput improvement; its observed total replay rate was about 16% lower than the earlier 1,500 run. The available memory samples do not prove a peak-to-peak comparison, but 2,000 used more memory in the sample we captured and did not improve throughput. Keep **1,500** as the default.

This replay measures how quickly one consumer can catch up on a fixed retained backlog while the Flink jobs are paused. It does not establish sustained producer-versus-consumer behavior under simultaneous live production. To validate that final objective, run a separate bounded-load test after the system is idle/stable, recording producer rate, S3-confirmed consumer rate, Kafka lag and disk use over time. Do not purge Kafka as part of that test.

## 20. Bounded producer-to-Bronze measurement (2027-01-01)

### 20.1 Starting state and credential check

The stack was running with both Flink jobs, Bronze, Kafka, PostgreSQL, and LocalStack. The synthetic market simulator was not running. Resource sample before adding input:

```text
flink-taskmanager   2.29GiB / 3GiB   1.10%
lakehouse-consumer  60.13MiB / 768MiB 0.07%
price-history-projector 38.08MiB / 256MiB 126.96%
kafka               500.9MiB / 7.75GiB 0.51%
```

Offset baseline at 2027-01-01 16:18:45Z:

```text
price-decision-events.v1 earliest=163122 end=193963
Bronze next_offset=193963
```

At 16:19:55Z, before market input:

```text
market-price-bridge.v1 end=448400
price-decision-events.v1 end=193963
Bronze next_offset=193963
```

The renewal script reported the live session valid until `2027-01-01T16:57:01Z`; no credential restart was needed. No credentials were printed or added to files.

### 20.2 Short full-stack preflight and discovered submit-image mismatch

The configured market simulator command was:

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  --profile cdc --profile engine --profile market-simulator \
  run -d --rm --no-deps market-kafka-simulator
```

It uses `MARKET_SIMULATOR_TICK_INTERVAL_SECONDS=8`. On the first short attempt, four ticks published 288 events to `market-price-bridge.v1`. The market topic advanced `448400 → 448688`, but decisions stayed at `193963`. The TaskManager sample was `2.573GiB / 3GiB` (85.8%) and the simulator was stopped immediately after crossing the 80% test guardrail. By the time the simulator was stopped, a further 288 events had entered Kafka: the source topic end was `448976`. No topic or S3 data was deleted.

The price job then failed repeatedly with:

```text
AttributeError: 'DynamoDbSinkFunction' object has no attribute 'kafka_bootstrap'
```

Its input consumer group was behind at offset `448400`, with log end `448976` (lag 576). Investigation showed the job had been submitted from `compose.engine.yml` without `compose.price-history.yml`. The JobManager/TaskManager were using `pms-platform-flink-history:0.1`, which applies the Kafka publishing patch, while the submit container came from the upstream image. The serialized Python sink object therefore lacked fields required by the patched runtime.

The failing job was canceled and restored from the existing savepoint using the correct patched overlay:

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml -f compose.price-history.yml \
  --profile cdc --profile engine run --rm --no-deps \
  -e FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/benchmark-maintenance-20270101/savepoint-cbee08-0a087015a2b4 \
  flink-submit
```

It was submitted as job `b15baabcb7b3e146fa24b7ad692ff612`. It replayed the 576 retained market events, emitted 960 price-decision records, and Bronze advanced to `194923`. The price job was `RUNNING` with all 17 tasks. The `market-pulse-job` was then paused with a savepoint to keep the TaskManager below the test memory guardrail during the sink-focused window.

### 20.3 Isolated sustained window: price engine plus Bronze

The price engine and Bronze consumer remained active; `market-pulse-job` was paused. The market simulator ran at its configured eight-second tick. Its container was started with the command above and later stopped with:

```sh
docker stop --time 10 pms-engine-application-market-kafka-simulator-run-19093fb6639a
```

The simulator started at approximately 16:29:22Z and stopped at 16:37:59Z (about 517 seconds). At the start, source end was 448976 and decision end/checkpoint were both 194923. At stop:

```text
market-price-bridge.v1 end=452216       (+3,240 source events)
price-decision-events.v1 end=200319     (+5,396 price decisions at this sample)
Bronze next_offset=200203               (116 behind at this instant)
```

The writer persisted the remaining batch on its next flush. At 16:38:03Z:

```text
price-decision-events.v1 end=200323
Bronze next_offset=200323
```

The four additional decision records were already in the stream after the stop sample; after the final flush the checkpoint exactly matched log end. This is one partition, so the end/checkpoint delta is the measured sink lag. The partial difference of 116 records at the stop sample was one in-flight batch, not a growing retained backlog.

The approximate source rate during the simulator window was `3,240 / 517s = 6.3 market events/s` (about 376/min). The engine produced about 5,400 decision events over the window and final flush, roughly 10.4 decisions/s (about 620/min). Bronze confirmed the same 5,400 offsets and caught up after the final flush. At a sampled 60-second interval near the end, decisions advanced by 956 while the checkpoint advanced by 840 at the instant; its next 120-record batch took the checkpoint to the log end about four seconds later.

Representative Bronze batch writes during the sustained window were 120 records each, with S3 PUT/write times around 299–444 ms (one observed batch 764 ms). Since the live event rate was far below 1,500 records per batch, the five-second flush interval emitted smaller objects; the batch-size ceiling was not reached. No new S3 timeout or Bronze write error was observed.

Resource samples with only the price engine job active were stable around:

```text
flink-taskmanager   2.285–2.308GiB / 3GiB (76–77%)   104–120% CPU
lakehouse-consumer  67.8–68.1MiB / 768MiB
kafka               about 484–485MiB / 7.75GiB
```

Docker CPU percentages are expressed relative to one core; values near 105% represent roughly one busy core, not 105% of the whole Mac. Memory stayed below the 80% guardrail in this isolated window.

### 20.4 Full-stack memory and recovery checks

The `market-pulse-job` was restored from savepoint `file:/checkpoints/benchmark-load-20270101/savepoint-1f7bca-00555fb3b31f`. The correct `compose.price-history.yml` overlay was used so the submitter and runtime both use the patched image. Both jobs were confirmed `RUNNING` with 17/17 and 7/7 tasks. The market simulator remained stopped.

With both Flink jobs active and no injected market load, repeated samples were about `2.555–2.575GiB / 3GiB` (85–86%) and around 105% CPU. This is above the earlier 80% memory guardrail. The task manager has a 3-GiB limit; its process RSS included one Java process around 1.76 GiB and Python workers around 460 MiB and 393 MiB. The isolated price-engine-plus-Bronze test fit below 80%, but the complete pair of Python Flink jobs did not. No additional producer load was run with both jobs active.

The UI price-history projector had separately exited at 16:24Z after Kafka returned `UnknownMemberIdError` while committing; `OOMKilled=false`. It was restarted with `docker compose ... up -d --no-deps price-history-projector`, projected the retained decisions, and caught up:

```text
pms-ui-price-history-v1 current_offset=200323 log_end=200323 lag=0
Bronze next_offset=200323
price-decision-events.v1 end=200323
```

Latest sampled Kafka log-directory sizes were:

```text
market-price-bridge.v1-0       230488 KiB
price-decision-events.v1-0     194700 KiB
```

The decision topic has a configured 2-GiB per-partition byte cap; its sampled directory size was about 9.3% of that cap. These are final sizes only; a pre-test size baseline was not recorded, so this run does not estimate incremental bytes per second. No Kafka records were purged.

### 20.5 Decision supported by this run

For the synthetic market generator at its configured tick, the single price-engine-to-Bronze path kept up over the approximately nine-minute window: the final S3 checkpoint reached the output-topic end, and the UI projection also reached that offset. This supports that Bronze is not the bottleneck at this tested rate when one Flink job is active.

It does not validate the full stack under load: both Flink jobs together used 85–86% of the 3-GiB TaskManager limit even after the generator stopped, and the first attempt crossed 80% after a few ticks. Therefore the next full-stack load test is blocked on a resource decision or memory optimization (for example reducing PyFlink worker memory or assigning more TaskManager capacity). The market simulator is stopped; both Flink jobs, Bronze, Kafka, and the UI projector are restored/running, and Bronze/UI offsets are caught up at 200323.
