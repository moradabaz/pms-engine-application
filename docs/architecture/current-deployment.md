Latest feature acceptance (2027-01-02): strategy changes directly reprice cached apartments in platform Flink image **0.5**, without financial updates. Final strategy/discount API times 5.576s/5.006s; 64 offline tests and real savepoint recovery passed. History reconciled at 252498. All services are stopped; [latest manifest](../reports/evidence/2027-01-02-strategy-trigger/recovery_manifest.json), [full evidence](../reports/2027-01-02-strategy-trigger-implementation.md). Earlier snapshots below are historical.

Latest controlled run (2027-01-02): corrected images were built and restored; a 341.8-second drained idle window measured mean CPU TaskManager 5.41%, mirror 0.27%, projector 1.16%, max TaskManager memory 60.79%. S3/UI/Kafka reconciled at offset 251769. The initial overlapping JVM startup exceeded 500% and was safely stopped; sequential capped startup succeeded. Both fresh savepoints are recorded in the [recovery manifest](../reports/evidence/2027-01-02-idle-cpu/recovery_manifest.json). All services are now stopped and temporary CPU limits removed. Strategy option 2 is accepted in [ADR 0004](../adr/0004-strategy-triggered-recalculation.md), not yet implemented. Earlier dated statuses below are historical.

# Current demo deployment

Offline CPU follow-up (2027-01-02): all containers are stopped. The approved producer-client correction is prepared in Flink 0.3/history 0.2 recipes (kafka-python 2.2.15), with 16 host-side offline tests passing. New images are not built/deployed. The separate projector 2.2.17 correction is now approved and prepared in Dockerfile target projector/image pms-platform-projector:0.1; eight offline projector tests pass. Its image is not built/deployed, and real recovery/idle CPU remain unverified. See [the CPU investigation](../reports/2027-01-02-idle-cpu-investigation.md).

Current acceptance update (2027-01-02): both jobs were restored with the standard memory budget (3-GiB container, 512-MiB heap, 512-MiB managed, 96-MiB network). Platform image `0.2` includes history publishing and market-window weight output. API/calendar coverage for 30 apartments, autonomous bookings/cancellations and temporary price expiry were verified. Strategy-only recalculation still needs a cost event and remains an acceptance gap. See [the acceptance log](../reports/2027-01-02-first-cut-acceptance.md) and [the checklist](rms-ui-checklist.md) for latest status. The dated snapshot below is retained as historical context.


This diagram records the local integration experiment, not a production deployment. The configured stack has thirteen long-running service containers when all profiles are enabled; one-shot setup containers are excluded. As of 2027-01-01 16:43Z, Kafka, PostgreSQL, API, LocalStack, both Flink jobs, the Bronze consumer, and the UI history projector are running; the synthetic market simulator is stopped. Bronze and UI projection are caught up at decision offset 200323. The TaskManager last measured 2.555 GiB / 3 GiB (85%) and about 105% of one CPU core, so no additional synthetic load is planned until memory headroom is addressed. The real S3 bucket is in the approved personal AWS account. The macOS LaunchAgents are host processes, not containers.

```mermaid
flowchart LR
    browser[Browser / property manager]
    api[API and UI container]
    projection[Price history projection container]
    simulator[Reservation simulator container]
    postgres[(PostgreSQL container)]
    debezium[Kafka Connect and Debezium container]
    kafka[(Kafka container)]
    zoo[ZooKeeper container]
    market[Synthetic market publisher container]
    mirror[Payment replay mirror container]
    jm[Flink JobManager container]
    tm[Flink TaskManager container]
    checkpoint[(Local checkpoint volume)]
    localstack[LocalStack container]
    dynamo[(Emulated DynamoDB)]
    consumer[History consumer container]
    s3[(Real S3 / Iceberg)]
    renew[macOS renewal LaunchAgent]
    backup[macOS daily backup LaunchAgent]
    sts[AWS STS / scoped role]

    browser -->|Calendar, apartments, reservations, rules| api
    api <-->|Portfolio, stays, costs, rules| postgres
    simulator -->|Synthetic stays and cancellations| postgres
    postgres -->|Changes to PMS records| debezium
    debezium -->|CDC events| kafka
    kafka -->|payment-events.v1| mirror
    mirror -->|price-engine-payment-replay-live.v2| kafka
    zoo <--> |Broker coordination| kafka
    market -->|Synthetic market observations| kafka
    kafka -->|PMS and market events| tm
    jm -->|Schedules pricing and five-minute metrics| tm
    jm <--> checkpoint
    tm <--> checkpoint
    tm -->|Current prices and five-minute windows| dynamo
    dynamo --- localstack
    api -->|Current prices and market windows| dynamo
    tm -->|Price decisions| kafka
    kafka -->|Decision log| consumer
    kafka -->|Recent decisions for UI| projection
    projection -->|Apartment/night chart projection| postgres
    consumer <-->|Iceberg catalog and offsets| postgres
    consumer -->|Iceberg data and metadata| s3
    renew -->|Assume role| sts
    renew -->|Replace temporary session| consumer
    backup -->|Read consistent PostgreSQL dump| postgres
    backup -->|Write and verify backup| s3
```

The producer writes DynamoDB first and Kafka second; they are not one atomic transaction. A 930-row DynamoDB snapshot was validated and published to the history topic, then merged to S3/Iceberg. Kafka retention is bounded and serves as a temporary recovery buffer; the cold writer's checkpoint was verified at the topic end after this seed. The API chart uses a recent PostgreSQL projection. The host LaunchAgent checks every five minutes and renews the one-hour role session when at most twenty minutes remain, only for a running history worker; a stopped worker remains stopped. It depends on a logged-in macOS user, Docker Desktop, valid source profile credentials, network access and a running AWS service. It does not configure EC2 credentials. A second agent checks for a verified PostgreSQL backup at least every 24 hours; S3 expires current backup objects after seven days. See the [recovery runbook](../runbooks/history-recovery.md) for verified scenarios and outstanding limits.

The market publisher reuses the upstream generator but bypasses Kinesis because the local Kinesis subprocess exhausted memory. It publishes today plus 30 future nights, with an eight-second tick (about 248 seconds to revisit each night). The active payment replay topic is `price-engine-payment-replay-live.v4`; the price job uses the fresh `pms-price-rebuild-live-v4` consumer group, and the v3 topic remains preserved as recovery evidence. Configuration must checkpoint before payment events are replayed because the engine drops payments that arrive before their configuration. A mirror crash after publish and before offset commit can replay a payment; the price job keys cost lines by event ID. `RUNNING` Flink jobs and the API's configured feed status do not prove that prices are current or all data are present. The API withholds decisions older than five minutes or known to use mismatched strategy or manual override; this is only a partial safeguard.

An isolated cold-rebuild rehearsal restored PostgreSQL from the verified S3 backup, recreated Debezium and Kafka, rebuilt prices for all 30 apartments, rendered the English calendar, and wrote a test decision to an isolated LocalStack Iceberg bucket. The restored catalog also read the pre-existing history from real S3. A later live-pricing incident was recovered with a configuration-first rebuild and fresh payment CDC; the API returned current prices for all 30 apartments before the user requested a full shutdown. See the [post-mortem](../postmortems/2026-12-30-live-pricing-recovery.md). The recovery does not prove recovery after loss of the Mac: Kafka, LocalStack and Flink savepoints remain on local Docker volumes, and there is no off-host backup for those states.
