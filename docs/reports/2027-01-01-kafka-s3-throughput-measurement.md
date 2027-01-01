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
