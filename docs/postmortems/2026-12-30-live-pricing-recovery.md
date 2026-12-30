# Post-mortem: live pricing stopped updating

**Date:** 2026-12-30  
**Status:** Live pricing recovered and verified before the user requested a full stack shutdown. Cold-history catch-up remains open.

## Impact

The dashboard returned no current prices for apartments even though both Flink jobs reported `RUNNING`. The API returned `pricing_connected=true` but zero prices across the queried nights. This was a real calculation pipeline failure, not a UI rendering issue.

## What happened

The price job resumed with source offsets at the end of its payment/configuration inputs, but its state did not contain usable cost aggregates for price decisions. Market signals continued to enter the job, while the final decision sink emitted zero records. The Kafka payment snapshot needed to rebuild that state had expired: both `payment-events.v1` and the old `price-engine-payment-replay.v1` had earliest and log-end offset 120.

The payment mirror also had an independent code defect. `scripts/mirror_payment_events.py` constructed `OffsetAndMetadata` without the required `leader_epoch`. Each attempt published a record, then failed while committing the source offset. Docker reported the older container as `Exited 137` with `OOMKilled=false`; the reason for that earlier exit code is not established. The later restart loop was conclusively caused by the `OffsetAndMetadata` `TypeError`.

## Recovery

1. Ran the preflight and checked container health, Kafka offsets, Flink checkpoints, API freshness and resource usage. Confirmed 30 durable `pms.payment_lines` rows, one per apartment, and a healthy Debezium connector.
2. Repaired the mirror to pass `record.leader_epoch` to `OffsetAndMetadata`.
3. Re-emitted current configuration rows via CDC without changing their business values. The existing price job still did not produce decisions, so it was stopped with a savepoint at `file:/checkpoints/savepoints/savepoint-00edb9-201af03001a6`.
4. Created the empty `price-engine-payment-replay-live.v2` topic and started a clean price job with consumer group `pms-price-rebuild-live-v2`. Waited until its configuration sources reached the topic log ends and a checkpoint completed.
5. Started the mirror from canonical offset 150 and emitted 30 current payment rows through PostgreSQL CDC. The mirror committed through source offset 180 and the new replay topic reached offset 30.
6. Confirmed the price job consumed those 30 payment rows and its final sink received 1,294 decision records. The API returned prices for all 15 apartments in each portfolio for 2026-12-30; the latest sample decisions were within the five-minute freshness limit.
7. `docker stats` then showed LocalStack at 279% CPU and 2.76/3 GiB, Flink TaskManager at 118% CPU and 1.19/1.5 GiB, and the payment mirror at 103% CPU. The user asked to stop everything. The full compose stack was stopped without deleting containers or volumes; `docker ps` confirmed none of this project remained running.

## Root causes

- **Flink state and offset drift:** the prior live job had advanced source offsets but did not have usable cost state for recomputation. `RUNNING` and zero Kafka lag did not prove that keyed and broadcast state were complete.
- **Expired replay data:** topic offsets had advanced past the payment snapshot. The previous `replay_payment_events.py` run therefore copied zero records, despite the old group offset appearing caught up.
- **Mirror commit bug:** the mirror used the wrong `OffsetAndMetadata` constructor signature for the installed `kafka-python` version, causing publish-then-crash retries.
- **Insufficient preflight coverage:** checks did not compare earliest retained offsets, final sink progress and current API prices before operation.

## Corrective and preventive actions

- Added the [price pipeline preflight](../runbooks/price-pipeline-preflight.md), including topic earliest offsets, final sink movement, current-price freshness, mirror restart count and memory/CPU headroom.
- Fixed the mirror's offset commit and added a fresh replay topic/group configuration for configuration-first rebuilds.
- Updated the runbook to require a configuration checkpoint before payment replay and to record the exact handoff offset.
- Preserve the prior v1 topic and old job savepoint for incident evidence. Do not reset Kafka offsets or remove checkpoints as an initial recovery step.

## Remaining work

- The full stack is stopped. A new preflight is required before starting it again.
- The recovered v2 job's last completed checkpoint was `file:/checkpoints/price-engine-payment-replay/b01d26bb18c8df05c05f3dec6fa11284/chk-12`. The emergency stack stop did not take a stop-with-savepoint for this job, and restoring from that automatic checkpoint has not been verified. Do not assume a plain Compose restart restores the keyed pricing state; use a controlled configuration-first rebuild if the state cannot be restored and verified.
- At shutdown, the cold-history consumer's PostgreSQL offset was 157,532 while `price-decision-events.v1` was at 160,537, a backlog of 3,005 records. The container had restarted 17 times. S3 catch-up and consumer stability were not verified after the pricing repair.
- The 279% LocalStack CPU and near-limit memory spike was not isolated to one internal LocalStack service. Recheck resource use after a controlled restart and limit market replay/load if it recurs.
