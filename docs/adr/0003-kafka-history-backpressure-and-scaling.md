# ADR 0003 · Kafka price-history backpressure and scaling

Status: proposed; pending architect validation.

Date: 2027-01-01

## Context

`price-decision-events.v1` is the durable handoff from the Flink pricing job to the cold-history consumer. The consumer writes Iceberg data and metadata to real S3, then advances its checkpoint in PostgreSQL. Kafka retention is finite and does not wait for the Iceberg consumer. If Kafka deletes a segment before the consumer has committed those offsets, the missing decisions cannot be recovered from this topic.

The current topic has one partition, replication factor 1, a 24-hour time limit, a 2 GiB size limit per partition, and 64 MiB log segments. The current writer requires exactly partition 0, uses one active process protected by a PostgreSQL advisory lock, reads batches of up to 1000 by default, refreshes the Iceberg table, deletes matching `decision_id` values, appends the batch, and only then advances the PostgreSQL offset. This is at-least-once delivery with idempotent replacement by `decision_id`; it is not an atomic transaction across Kafka, Iceberg/S3 and PostgreSQL.

Kafka applies retention to log segments. With the default `delete` policy, either the time limit or the per-partition size limit can trigger deletion. Kafka does not use a consumer's offset to protect unread records. Retention is therefore a temporary buffer, not a guarantee that a slow consumer can catch up. See the [Kafka topic configuration reference](https://kafka.apache.org/44/configuration/topic-configs/).

## Evidence from the controlled demo run

- The controlled run started at `2027-01-01T12:50:28Z` with Kafka log end and the S3 consumer checkpoint both at offset `190483`. The market simulator ran for about 233 seconds and was stopped when Flink TaskManager memory crossed the 80% guardrail. Kafka log end reached `193963`, an increase of 3480 records, or about 896 records/minute over this short run. This is a bounded demo observation, not a steady-state producer benchmark.
- At the stop sample, the S3 checkpoint was `191603`, leaving 2360 records to persist. With the producer stopped, the checkpoint reached `193963` at `12:58:28Z`, matching Kafka's log end. The observed drain took about 247 seconds, or about 573 records/minute averaged across the interval. This interval includes irregular batch/commit timing and is not an isolated sink benchmark.
- The consumer log shows a 1000-record commit at `12:57:04Z` and the final 360-record commit at `12:58:28Z`; other sampled 1000-record commits were irregular. Therefore the measured evidence supports “consumer lag grew during this run and drained after production stopped,” but it does not establish a stable sink capacity or explain whether the limiting factor is Iceberg commit latency, scheduling, network, or transient retries.
- At the end of the run, TaskManager used about 2.40 GiB of its 3 GiB limit (80%) and about 105% CPU in the sample. The history consumer used about 349 MiB of 768 MiB and near-zero CPU in the final sample. No OOM was observed. The simulator was stopped at the memory guardrail; this was a safety stop, not a failed S3 write.
- A previous partition sample reported 134928553 bytes for 25201 retained records, about 5.35 KB/record as a rough average. Combining that historical average with the new short-run rate and the 2 GiB per-partition limit gives a rough order of magnitude of 6.5 hours of remaining size headroom from that old snapshot, rather than a reliable forecast. The measurements are from different snapshots; segment boundaries, compression and event-size mix vary. Kafka can delete eligible segments without consulting consumer progress, so this is not a guaranteed recovery window. The separate 24-hour limit may apply first if volume is lower.
- Final verification for this run: Kafka `price-decision-events.v1` partition 0 log end `193963`; PostgreSQL checkpoint for `pms-price-history-cold-v2` also `193963`. A prior PyIceberg scan read the updated S3 table. This proves catch-up for the measured range, not ongoing capacity.
- A prior PyArrow `HeadObject` request for an Iceberg metadata JSON returned HTTP 400 without a response body. AWS CLI and PyArrow 18.1 with a fresh session of the same role both read that exact object, and the restarted consumer subsequently committed all remaining batches without repeating the error. The original 400's root cause is not established.
- The market simulator is paused. The S3 consumer is caught up at the last measured log end. No sustained producer-plus-consumer capacity test has been completed.

## Options

### A. Keep one partition and improve the current writer

Tune and measure batch size, flush interval, conversion and Iceberg commit cost. The current merge path performs a table refresh, delete-by-ID and append for each batch; reducing commit overhead may improve throughput. Increase the worker's CPU or memory only when measurements show those resources are limiting.

Advantages: smallest architecture change, preserves the existing topic and per-partition order, and avoids a data migration.

Costs: one partition still limits consumer-group parallelism to one active consumer for this topic. Larger batches use more memory, delay visibility and increase the amount of work replayed after a failure. More CPU or memory alone may not improve a commit- or network-bound writer.

### B. Add partitions to the existing topic

Kafka can add partitions, but it does not redistribute existing records. Existing backlog remains in partition 0. New keyed records can map to a different partition after a partition-count change, which can affect per-key ordering. The current writer rejects a topic that has more than partition 0, so this is not a supported live change. Kafka documents that partition expansion does not move existing data in its [basic operations guide](https://kafka.apache.org/41/operations/basic-kafka-operations/).

Advantages: may enable parallel processing of future events after the producer and consumer are changed.

Costs: does not drain the old partition's backlog, increases coordination and offset-management requirements, can alter key placement, and cannot be rolled back by reducing the partition count.

### C. Create a versioned, partitioned history topic

Create a new topic with a deliberate partition count and key, update the producer and consumer, then perform a controlled backfill or cutover. A key such as `apartment_id` could preserve ordering for one apartment, subject to validation of the event contract. The consumer needs independent progress per partition and a safe strategy for concurrent Iceberg commits. Migration must handle duplicates and prove that the old topic's retained range was copied before retiring it.

Advantages: enables planned consumer parallelism and gives a clean migration boundary.

Costs: largest implementation and operational change; requires an explicit migration, deduplication and recovery plan. Kafka guarantees order within a partition, not a total order across partitions.

### D. Increase Kafka disk or retention

Increase broker storage and/or `retention.bytes` or `retention.ms` to make the recovery window larger. `retention.bytes` is per partition, so total topic retention capacity scales with partition count.

Advantages: more time for recovery and less risk during short outages.

Costs: extra disk and, with replicas, extra replicated storage. It does not improve the consumer's throughput; if the consumer remains slower than the producer, the buffer still fills and old segments eventually expire.

### E. Apply producer backpressure

Slow, coalesce only semantically superseded events, or pause nonessential producers when lag or retention headroom crosses an agreed threshold. The demo has already used a paused market simulator while the S3 consumer drained the backlog.

Advantages: immediate control of backlog growth and low implementation cost for the demo.

Costs: price updates become less frequent or temporarily stale. Coalescing must preserve all changes needed for correct price decisions and audit history.

### F. Add brokers, replicas or larger instances

More broker resources can increase disk and network capacity; replication improves availability and durability. More consumer instances do not parallelize a single partition in one consumer group. A single partition's leader remains the active read/write path for that partition.

Advantages: useful for broker availability, higher aggregate load across partitions, and larger storage budgets.

Costs: higher operating cost and replication traffic. It does not automatically make Iceberg commits faster or solve a one-partition consumer bottleneck. The local demo's replication factor 1 is not a production durability configuration.

## Proposed direction

Keep the current one-partition topic for the first cut, but treat the current simulator cadence as unsafe for unattended continuous operation until a longer measured run demonstrates the consumer can keep up with headroom. In this sample, the observed producer rate was about 896 records/minute, the consumer fell 2360 records behind during the run, and it drained that backlog at about 573 records/minute after the simulator stopped. Those figures point to a sink deficit in this run, but the variable commits and short duration do not justify sizing a production system from them alone.

Do not add a partition as an emergency way to move old records: Kafka will leave the old records in partition 0, and the consumer currently rejects multiple partitions. Next, instrument commit duration and retries, run a longer bounded steady-rate test below the memory guardrail, and test batch/commit-path tuning on the current single-writer design. Keep producer pause/throttle as an operational backpressure control. Use retention or extra disk only as a measured recovery buffer, not as a throughput fix. If a repeatable writer deficit remains, lower demo production cadence or design a versioned partitioned topic with an explicit migration plan.

Do not confirm a partition count or hardware upgrade yet. The evidence supports a provisional operational recommendation (pause/throttle and investigate the writer before continuous simulation), but it cannot distinguish whether tuning one writer will be sufficient from whether parallel consumers are needed. Revisit the architecture choice only after measuring sustained producer and sink rates, commit latency and catch-up time against an agreed recovery objective.

## Demo cadence experiment — 2027-01-01

For the demo, the market simulator now sends two representative market segments every eight-second tick and the other 16 segments every fifth tick. The full-frequency control sent all 18 segments every tick. In short A/B windows with `market-pulse-job` paused, the reduced profile emitted 152 market records/minute and 532 price decisions/minute; the control emitted 576 and 914 respectively. That is a 73.6% reduction in market records and a 41.8% reduction in decisions for these samples. TaskManager memory remained near 78% in both windows and CPU stayed around one busy core, so this is a traffic reduction, not evidence that the worker's resource ceiling has moved.

This cadence is adopted as a demo setting, not as a production capacity decision. The full two-job stack had reached 86% TaskManager memory before the run, so `market-pulse-job` was saved and paused; full-stack sustained-load validation remains open. Bronze caught up to the final price topic offset after a transient `RequestTimeTooSkewed` S3 error; the cause of the rejected request time is not confirmed. No Kafka records were purged.

The requested two-apartments-per-city behavior is currently approximated at market-segment granularity. APT-001/002 share the Barcelona/Eixample/one-bedroom segment; APT-016/017 share the Madrid/Centro/one-bedroom segment. All apartments in those two segments receive the normal cadence. The event contract has no apartment ID, so exact per-apartment throttling requires a separate event-model design. Full commands, timestamps, offsets, resources, S3 verification and the incident trace are recorded in the [apartment frequency measurement log](../reports/2027-01-01-apartment-frequency-measurement.md).

## Measurement and safety plan

1. Measure, over a sustained interval, producer records/s and bytes/s, S3 persisted records/s and bytes/s, Iceberg commit latency, Kafka log size, earliest and end offsets, PostgreSQL next offset, oldest pending-record age, CPU and memory.
2. Measure both steady state and catch-up. If producer rate is `λ` and sink rate is `μ`, catch-up while the producer continues is possible only when `μ > λ`; approximate catch-up time for backlog `B` is `B / (μ - λ)`. When producers are paused, catch-up time is `B / μ`.
3. Before each run, calculate retention headroom from current bytes and offset lag. Stop or throttle the demo producer before the projected retention boundary can overtake the committed Iceberg offset. Alert on lag growth, not just a high absolute offset.
4. Preserve fail-closed behavior: if Kafka's earliest retained offset is newer than the stored next offset, stop and reconcile from an authoritative source. Do not reset the offset or silently skip records.
5. Test a new partitioned design using a disposable topic first, including crashes around Iceberg commit and PostgreSQL checkpoint updates, duplicate replay, ordering by the chosen key and a controlled backfill.

## Decisions for architect validation

- What peak producer rate and burst duration must the demo and initial production support?
- What is the maximum acceptable time to drain a backlog after an outage?
- Should the first cut preserve the current simulator cadence and optimize the writer, or lower the cadence to fit a bounded demo?
- What lag/retention headroom should trigger warning, producer throttling and an emergency pause?
- If a new topic is needed, what partition key and initial partition count preserve the required ordering while meeting the target throughput?
- What production broker count, replication factor, availability-zone spread and disk budget should Terraform provision?

## Follow-up: explicit Flink memory budget experiment

The opt-in `compose.flink-memory-experiment.yml` profile was tested with both Flink jobs restored from savepoints. Heap 512 MiB, managed memory 512 MiB and network buffers 96 MiB produced a derived process budget of 1728 MiB inside the unchanged 3-GiB container. Across 31 automatic samples over roughly six minutes, memory was 67.92–70.71%; both jobs completed checkpoints and final Kafka/Bronze offsets matched at 223659. The synthetic producer was then stopped and both jobs remain running. This supports a bounded demo experiment, not sustained production capacity. Several parameters and the process lifetime changed together, so heap-only causality is not established. Full evidence and defense wording are in the [memory investigation](../reports/2027-01-01-flink-memory-investigation.md).

## Longer memory trial: interrupted

The requested 30-minute follow-up stopped safely when Bronze exited with S3 `RequestTimeTooSkewed`, after 128 resource samples through 25m50s of monotonic elapsed time. Multiple UTC discontinuities prevent treating it as uninterrupted load. Memory ranged 71.09–74.32%; both jobs survived, and the 75% warning/80% stop thresholds were not reached in the samples. Recovery persisted the remaining 184 records and Kafka/Bronze matched at 238443. This supports memory headroom for the tuned demo profile but leaves long-duration end-to-end stability unvalidated. Commands and outputs: [soak log](../reports/2027-01-01-flink-memory-soak.md).

## Demo configuration promoted — 2027-01-02

The architect selected the tested memory distribution as the habitual demo setup. `compose.engine.yml` now sets heap 512 MiB, managed 512 MiB and network 96 MiB under the unchanged 3-GiB limit, with two slots. Runtime and submitter default to the same patched platform image. `scripts/demo-compose` fixes the standard Compose files; the former memory-experiment overlay is compatibility-only. Explicit producer startup and 75% warning / 80% load-stop remain required. This is a demo decision, not an EC2 capacity or availability claim. Subsequent acceptance evidence is in [the acceptance log](../reports/2027-01-02-first-cut-acceptance.md).
