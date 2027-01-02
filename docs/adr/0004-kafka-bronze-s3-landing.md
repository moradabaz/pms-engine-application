# ADR 0004: Land Kafka price decisions in S3 Bronze before Iceberg

Status: accepted; local AWS-backed Bronze implementation and retained-range replay verified. The Bronze default batch size is 1,500.

Date: 2027-01-01

## Context

The first cold-history worker read `price-decision-events.v1` and updated an Iceberg table directly. For every batch it refreshed the table, deleted matching `decision_id` values, appended the new rows, and then advanced a PostgreSQL checkpoint. In that earlier direct-Iceberg test, batch size 2,000 processed an 18,000-record range about 2.42 times faster than 1,000, but reached a sampled 650 MiB of its 768 MiB memory limit. That result applies to the Iceberg writer, not the current Bronze JSONL sink. Direct Iceberg commits also couple Kafka catch-up speed to catalog and table-commit work.

The project needs a durable cold archive that can accept the Kafka log independently from later analytical modeling. The current topic is one partition, replication factor one, with 24-hour or 2-GiB retention. PostgreSQL stores consumer progress. The active UI projection and existing Iceberg consumer have separate checkpoints.

## Decision

Write retained price-decision events as immutable, gzip-compressed JSON Lines objects in S3 Bronze. Do not update Iceberg from this Kafka consumer. A later pipeline will read Bronze, validate and normalize the payload, deduplicate by Kafka identity/decision ID as appropriate, and build Parquet/Iceberg analytical tables.

Use the prefix shape:

```text
warehouse/bronze/price-decisions/
  ingest_date=YYYY-MM-DD/
  resource_name=price-decision-events.v1/
  kafka_partition=0/
  offset_start=<inclusive>_offset_end_exclusive=<exclusive>.jsonl.gz
```

There is no hour path component. `ingest_date` comes from the Kafka record timestamp in UTC; records without a usable Kafka timestamp fall back to the batch load date. Each JSON line contains these audit/source fields:

- `_loaded_at`: UTC time when the writer formed the batch.
- `resource_name`: Kafka topic name.
- `kafka_topic`, `kafka_partition`, `kafka_offset`, and `kafka_timestamp_ms`.
- `payload_encoding` and `payload`: original event value, preserved as UTF-8 text or base64 when it is not valid UTF-8.

The first cut keeps one partition and one active Bronze writer. It defaults to a batch size of 1,500 and a five-second flush interval; the writer validates batch sizes from 1 to 5,000. The application stores the next Kafka offset in PostgreSQL only after all S3 objects for that batch return successfully.

### Confirmed Bronze batch-size decision (2027-01-01)

Keep the Bronze writer default at **1,500 records per batch**. A replay of the retained range `[163122, 193963)` processed the same 30,841 records at both sizes. Batch 1,500 took 23.004 seconds (about 1,341 records/second); batch 2,000 took 27.238 seconds (about 1,132 records/second). The 2,000 run therefore showed no throughput improvement. It used a separate S3 benchmark prefix and checkpoint.

The observed memory samples are not a peak-to-peak comparison: the 1,500 run recorded 96.66 MiB at completion, while the 2,000 run recorded 162.7 MiB in one sample during replay. The system conditions also differed: Flink jobs were active during the 1,500 run and paused for the 2,000 run. Treat this as directional evidence; retain 1,500 and require an equivalent controlled replay plus continuous memory sampling before changing it. The code, launcher, and Compose default remain 1,500.

This catch-up replay measures sink throughput on retained records, not sustained behavior while live producers are active. A separate bounded-load test must measure producer rate, confirmed S3 rate, Kafka lag, and broker disk use together.

Object keys include the source partition and offset bounds. A retry of the same batch range overwrites its deterministic object key. If a retry uses different batch boundaries or spans a different fallback date, duplicate Kafka records can exist in more than one object; the downstream Iceberg pipeline must deduplicate by `(kafka_topic, kafka_partition, kafka_offset)`. Delivery is at least once, not a distributed transaction between S3 and PostgreSQL.

## Consequences

Positive:

- The durable landing path no longer needs a PyIceberg refresh/delete/append for each Kafka batch.
- Raw event payloads and Kafka offsets remain available for replay and later schema decisions.
- Bronze ingestion and Silver/Iceberg transformation can be scaled and operated separately.
- Larger files reduce request and small-file overhead compared with tiny per-event objects.

Costs and limits:

- S3 Bronze is not an ACID table and is not directly equivalent to Iceberg query semantics.
- Replays can create duplicate source records; downstream processing must deduplicate using Kafka identity.
- S3 and PostgreSQL cannot commit atomically. The offset is advanced after S3 writes, so a crash between those actions can replay a batch.
- Every batch still requires memory for Kafka records and the compressed JSONL body. Batch size must be evaluated against the worker's 768-MiB container limit.
- Object storage, PUT requests, compaction, and later Iceberg writes have AWS costs. Bronze objects require lifecycle and retention decisions before production.
- The current topic remains a bounded recovery buffer. S3 persistence does not itself delete Kafka records; Kafka's configured retention controls log deletion.

## Operational controls

- Preserve fail-closed offset validation: if Kafka's earliest retained offset is newer than the PostgreSQL checkpoint, stop and reconcile rather than skip.
- Keep `pms-ui-price-history-v1` and Bronze checkpoints separate. A cold S3 checkpoint does not prove the UI projection has consumed the topic.
- Alert on Kafka lag, oldest pending-record age, S3 write errors, checkpoint age, object sizes, consumer memory, and Kafka log bytes.
- Do not manually purge Kafka messages until every required consumer has advanced past the deletion boundary or has been rebuilt from an authoritative archive.
- Keep the market simulator separate from a Bronze replay benchmark so input rate and sink rate can be measured independently.

## Validation evidence and open work

The 2027-01-01 batch replay and memory observations are recorded in [the chronological measurement log](../reports/2027-01-01-kafka-s3-throughput-measurement.md). The UI projector was recovered and caught up before cutover. The Bronze consumer then wrote the entire currently retained range `[163122, 193963)` using batch size 1,500: 30,841 lines with unique Kafka offsets in 22 gzip JSONL objects, about 6.99 MB compressed. The PostgreSQL Bronze checkpoint reached Kafka log end. Each line was verified to contain `_loaded_at` and `resource_name`; S3 keys use a date-only route with no hour component. This does not restore records that expired before offset `163122`.

A bounded synthetic market test kept the price-engine-to-Bronze path caught up when only `pms-price-engine` and Bronze were active: 3,240 market input records produced about 5,400 decisions, and the checkpoint reached the output-topic end after the final flush. `market-pulse-job` was paused to stay below the TaskManager memory guardrail. With both Flink jobs active, the TaskManager used about 85–86% of its 3-GiB limit even without injected load. Full-stack sustained-load validation remains open until PyFlink worker memory is reduced or TaskManager capacity is explicitly changed. The commands, offsets, batch logs, and samples are in the [chronological measurement log](../reports/2027-01-01-kafka-s3-throughput-measurement.md).

The Iceberg compaction/curation pipeline, Bronze schema contract, lifecycle policy, broker replication, and production-scale load target remain separate work. This ADR supersedes the earlier immediate direct-Kafka-to-Iceberg landing choice for the cold archive; the hot DynamoDB state and the UI PostgreSQL projection remain separate paths.

## Recovery after local host sleep

The platform Bronze writer now retries transient S3 clock/transport failures with identical object keys/bytes, then reopens failed Kafka/PostgreSQL sessions from the durable checkpoint with capped cooldown. Credential expiry keeps the worker alive for the existing host renewal service; permissions/configuration and retention gaps still fail closed. This preserves at-least-once delivery and downstream offset-based deduplication requirements. Fourteen unit tests and a real-S3 probe with injected skew/lost-response errors verified the change; no host clock changes were made. See [commands and results](../reports/2027-01-02-s3-wake-recovery.md).
