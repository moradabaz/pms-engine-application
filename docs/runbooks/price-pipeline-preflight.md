# Price pipeline preflight

Run this checklist before starting, stopping, restarting, deploying, replaying events, or changing the price pipeline. Record the time and results. A container marked `Up` or a Flink job marked `RUNNING` is not enough to proceed.

## Go/no-go checklist

- [ ] **Confirm the target and compose overlays.** Verify the repository, branch/commit, compose files and profiles used by the running demo. Do not assume the default compose stack is the connected pricing stack.
- [ ] **Check every required container.** Inspect `docker compose ... ps` and `docker ps -a`. PostgreSQL, Kafka, Connect, LocalStack, API, simulator, Flink JobManager/TaskManager, both Flink jobs' submit/runtime dependencies, history projector and lakehouse consumer must be present in the expected state. Investigate every `Exited`, unhealthy, restarting or unexpectedly missing container.
- [ ] **Check health and connectivity from the right network.** Verify service health endpoints and connections between containers. In this compose network Kafka's internal listener is `kafka:29092`; `localhost:9092` from inside the Kafka container is the wrong endpoint and can produce a false alarm.
- [ ] **Check Flink progress, not only job state.** Both `pms-price-engine` and `market-pulse-job` must be `RUNNING`. Capture source and final-sink record counters, wait at least 60 seconds, and confirm expected counters advance. Check the last completed checkpoint and its age. A running job with a stalled final sink is a no-go.
- [ ] **Check Kafka input and consumer progress.** Inspect topic partition counts, earliest retained offsets, log-end offsets, committed offsets and lag for market signals, bookings, canonical payments, replay payments and configuration topics. A group at zero lag can still be missing data if the topic's earliest retained offset has advanced. Confirm the payment replay mirror is running and its group is committing progress. Do not reset offsets or recreate a topic as a troubleshooting shortcut.
- [ ] **Check current prices end to end.** Query today's calendar for both portfolios and confirm every expected apartment has a current price. Confirm decision timestamps are within the API freshness limit (five minutes) and sample a DynamoDB item. `pricing_connected=true` alone does not mean prices exist or are fresh.
- [ ] **Check cold history progress.** Confirm the price-history projector and S3 consumer are running. Compare Kafka's price-decision log-end offset with the PostgreSQL Iceberg offset; verify it is advancing and there is no retention gap. Check temporary AWS credential renewal and S3 access without printing credential values.
- [ ] **Check resource headroom.** Record `docker stats --no-stream`, container limits, host memory pressure and restart counts. At 80% of a configured memory limit, investigate before adding load; at 90%, do not start a replay or other memory-intensive operation until headroom is restored.
- [ ] **Capture recovery markers before disruption.** Before restarting or replacing Flink, record fresh savepoint paths and confirm the referenced checkpoint volume is mounted. Preserve Kafka, PostgreSQL and checkpoint volumes. Do not combine a restart with an offset reset unless a reviewed rebuild procedure explicitly requires it.
- [ ] **Make the decision explicit.** Proceed only when the checks pass or the known exception has a documented, bounded recovery plan. If a check fails, keep the system unchanged, capture bounded logs/metrics, identify the failing stage, and then choose a recovery action.

## Read-only command starters

Run the same compose-file and profile list used to start the connected demo:

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  -f compose.price-history.yml --profile cdc --profile engine \
  --profile payment-replay ps

docker stats --no-stream

docker exec pms-engine-application-kafka-1 \
  kafka-consumer-groups --bootstrap-server kafka:29092 --list

docker exec pms-engine-application-kafka-1 \
  kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group pms-price-rebuild-live-v2

docker exec pms-engine-application-flink-jobmanager-1 \
  curl -fsS http://localhost:8081/jobs/overview

curl -fsS 'http://127.0.0.1:8090/api/calendar?property_manager_id=1&start=YYYY-MM-DD&nights=1&offset=0'
```

Use the current date for `YYYY-MM-DD`, repeat the calendar query for the other portfolio and inspect the returned prices and timestamps. These commands are starting points; use the actual container names and group IDs from the active deployment. Never paste output containing credentials or tokens into logs, tickets or chat.

## Incident found during the 2026-12-30 check

- Both Flink jobs appeared `RUNNING`, but the API returned `pricing_connected=true` and **zero prices** for today's calendar query. This is a failed end-to-end check.
- `payment-replay-mirror` was `Exited (137)`. Docker reported `OOMKilled=false`, so code 137 alone does not establish an out-of-memory cause. Its consumer group did not exist, which means the live payment tail was not active at the time of inspection.
- The canonical and old replay topics both had earliest and log-end offset 120, so **no payment records were retained** even though the old group's committed offset was 120. Offset equality did not prove that the 120-record snapshot was still available.
- Kafka was healthy and advertised `PLAINTEXT://kafka:29092`. A diagnostic using `localhost:9092` from inside the broker container failed because it targeted the wrong listener.
- Memory at inspection was below configured limits; TaskManager was about 68% and LocalStack about 45%. This snapshot does not explain the missing current prices.

The live price path was recovered by the configuration-first procedure documented in [history recovery](history-recovery.md). The user then requested that all containers be stopped after LocalStack exceeded 90% of its memory limit and the three busiest containers exceeded 500% combined CPU. The full incident record is in the [pricing recovery post-mortem](../postmortems/2026-12-30-live-pricing-recovery.md).

Do not treat the incident as resolved by a running Flink status or by S3 history continuing to ingest older decisions. The live calculation must produce a fresh decision, DynamoDB must hold it, and the API must return it. The entire local stack is currently stopped by request; rerun this checklist before restarting it.
