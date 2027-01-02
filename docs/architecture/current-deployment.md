# Current demo deployment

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
