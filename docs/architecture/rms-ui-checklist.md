# Bravo Manager RMS · first-cut acceptance checklist

Current evidence: [2027-01-02 acceptance log](../reports/2027-01-02-first-cut-acceptance.md). A checked item is limited to the recorded demo experiment; it does not establish production readiness.

## Accepted configuration and verified behavior

- [x] Make the tested memory distribution the standard: 3-GiB TaskManager, two slots, 512-MiB JVM heap, 512-MiB managed memory and 96-MiB network buffers.
- [x] Use the patched platform image for runtime and submitter by default; `scripts/demo-compose` fixes the standard files/profiles. The old memory overlay is compatibility-only.
- [x] Record the architect-accepted approximately 25-minute memory trial; warn at 75% and stop producers at 80%. Interrupted S3/host-time behavior remains documented honestly.
- [x] Recover S3 after transient clock/network errors with retries and durable-checkpoint replay; verify unit scenarios and a real-S3 probe. Keep Bronze batch size 1500.
- [x] Verify the English UI, grid calendar, navigation and direct-route reloads with the actual ES modules in a DOM harness. This is not a visual browser review.
- [x] Verify today's price coverage for all 30 apartments through the API and rendered calendar after controlled restore.
- [x] Verify the apartment history endpoint returns recent decisions for the chart; UI history remains a PostgreSQL projection, not a direct S3 query.
- [x] Verify autonomous reservation creation and cancellation with both jobs active; logs record the fixtures generated.
- [x] Verify portfolio isolation, concurrent booking overlap protection and reservation insert/cancel through CDC into Kafka.
- [x] Verify a temporary manager price, expiry, restoration of the ordinary price and audit preservation.
- [x] Verify the API withholds stale strategy versions, stale timestamps, invalid floors and expired manual exceptions.
- [x] Package market-window sample weights explicitly in the platform image; verify a weighted fixture and preserve the operator graph/accumulator shape during savepoint upgrade.

## Final acceptance checks

- [x] Verify three new contiguous five-minute windows and the weighted 15-minute average for all four zones after the packaging correction. Windows ending 01:25/01:30/01:35 UTC passed numerical comparison; the live detail view passed too.
- [x] Finish the corrected orderly stop/start rehearsal, including Kafka before ZooKeeper. The second full stop/start passed without retry; both jobs restored from fresh savepoints and all 30 current prices returned.
- [x] Reconcile a new decision across DynamoDB, Kafka, PostgreSQL and real S3 after restart; UI lag returned to zero. Final offsets and any subsequent rule-probe events are recorded in the acceptance log.

## Known acceptance gaps requiring design or explicit scope acceptance

- [x] Prepare the approved mirror/Flink producer-client correction: source pins now use kafka-python 2.2.15, new Flink 0.3/history 0.2 image tags and build assertions; 16 offline tests passed. Images are now built and verified in the controlled short idle run.
- [x] Prepare the approved projector-only Kafka 2.2.17 update: dedicated Docker build target/image, eight offline recovery/projection tests passing; API/simulator stay on 2.2.15.
- [x] Build/inspect corrected images and measure short drained idle: 341.8 seconds, 49 samples, TaskManager/mirror/projector mean CPU 5.41%/0.27%/1.16%; no idle resource-limit breach. All consumer lag zero; last decision reconciled to real S3 at offset 251769. Fresh savepoints retained; all services stopped. [Raw evidence and limits](../reports/2027-01-02-idle-cpu-investigation.md).
- [ ] Rehearse a forced live coordinator disconnect/host sleep with the new projector. This was not established by the successful steady-idle window.
- [ ] Generalize the tested sequential/capped startup and full-stack guard for routine on-demand operation; the first overlapping startup hit 582.82% and was automatically stopped.

- [x] Implement direct strategy-triggered recalculation in platform image 0.5, preserving financial facts, timestamps and cost expiry; existing/new state restored without discarding operators. [ADR 0004](../adr/0004-strategy-triggered-recalculation.md).
- [x] Strategy-only and discount-only API recalculation passed in 5.576s/5.006s with no cost/market events, unchanged payment checksum, version fencing and unchanged control apartment; original parameters restored as v19. [Full evidence](../reports/2027-01-02-strategy-trigger-implementation.md).
- [ ] Prove monotonic output under out-of-order input and independent DynamoDB/Kafka writes. Current display guards do not establish this and DynamoDB conditional version writes remain open.
- [x] Measure strategy-update-to-API latency against 30 seconds; browser refresh latency under load remains unmeasured.

## Subsequent work / declared demo constraints

- [ ] Archive five-minute windows and reservation/cost events for cold performance metrics; the current Bronze dataset archives price decisions only.
- [ ] Connect cold history to long-range charts and later dbt/MetricFlow models.
- [ ] Exact high cadence for two apartments per city requires an event-model decision. Current generation works at segment level: 16 apartments receive normal segment cadence and 14 receive slower cadence.
- [ ] EC2 sizing/cost, access controls/TLS, instance-role credentials and full host-loss restore require their own deployment acceptance. Local Docker-volume recovery does not prove recovery after volume loss.
