# Initial delivery plan

Status: initial scope approved by the architect; implementation in progress. The `pms-engine-application` remote was empty when cloned. The demo has two portfolios, 30 apartments and a 31-night pricing horizon (today plus 30 future nights).

1. Prepare the application repository, record source revisions, add architecture decisions, runbooks, tests and reproducible startup.
2. Adapt existing migrations to `pms` ownership, preserve `public.apartment_market_segments`, define common identifiers and versioned event contracts. Test migrations on clean and existing databases.
3. Implement portfolio, calendar, reservation, cost, strategy and override operations. Confirm reservations atomically with overlap protection. Keep agreed rates and audit parameter changes.
4. Integrate Debezium, Kafka, the market simulator, the pricing Flink job and DynamoDB. Convert `pms.reservation` changes to the engine contract. Integrate `market-pulse-job` and its three window tables. Test replay, restart, expiry and monotonic writes.
5. Deliver the manager UI: apartments, portfolio average by selected night, calendar, reservations, strategies and overrides. Add segment market prices and per-apartment booking and cancellation windows. Show scope, window, update time and missing data.
6. Publish price decisions to Kafka and materialize history into S3/Iceberg. Document retention and recovery limits.
7. Prepare Terraform and a Compose-based EC2 demo with restricted administrative access, TLS where configured, a reproducible revision and a smoke test. Estimate cost once region, instance, storage, traffic and DNS are selected.
8. Rehearse the demo, traffic bursts and restarts. Record p95 latency, booking latency, backlog, WAL, resource use and price coverage. Compare measured outcomes with the approved targets.

## Metrics from the engine

The existing `market-pulse-job` writes **five-minute** windows. `market_pulse_5min` records weighted mean, minimum, maximum and sample count for market prices by segment. `bookings_created_5min` records created reservations and an approximate mean profit for bookings with resolved costs. `bookings_cancelled_5min` records cancellations per apartment. The existing dbt marts refresh every **15 minutes** and belong to a later delivery. Aggregating three five-minute windows requires the correct weights and counts.

The recommended portfolio average for a selected night uses current apartment recommendations. Market averages are segment-level observations and may combine target nights. Reservation profit is an operational estimate and must include the count of unresolved costs. The API must query bounded ranges by segment or apartment instead of scanning all DynamoDB window tables.

## Documentation and quality gates

Maintain ADRs for ownership, CDC contracts, storage, manual exceptions and history. Maintain runbooks for startup, migration, seeding, backup and restoration, Connect/Flink recovery, lag and coverage. CI should check formatting, migrations, event contracts, overlapping stays, out-of-order prices, portfolio isolation, Terraform and Compose. Pin dependencies and keep real credentials outside the repository. Backup, recovery, security and performance remain unverified until rehearsed.

The planned EC2 demo concentrates services and LocalStack on one host. It is not a production availability design. Region and demo URL remain to be chosen before estimating or deploying. dbt, MetricFlow and AI are subsequent phases.

## Integration findings

The initial end-to-end rehearsal produced price decisions in DynamoDB, displayed them in the calendar and wrote Iceberg objects to emulated S3. Under load Kinesis stopped responding; a LocalStack restart was followed by missing S3 objects, an unusable Iceberg catalog and missing Flink checkpoints. The history consumer was stopped and the checkpoints moved to a shared local volume for a subsequent experiment. Neither the cause nor recovery is resolved; replay can lose early facts because the upstream operators skip records received before configuration. The API's age and configuration checks suppress known stale decisions but do not establish end-to-end correctness. First-cut acceptance remains blocked on these issues.

The local Kinesis subprocess subsequently reported `JavaScript heap out of memory`; reducing the producer rate did not eliminate the failure in the existing persisted environment. Market ingestion and the bridge are stopped pending investigation. LocalStack's historical documentation states that `PERSISTENCE=1` was a Pro feature, which is consistent with the observed loss; the exact behavior of the pinned image and account configuration still needs confirmation. References: https://blog.localstack.cloud/2022-07-13-announcing-localstack-v1-general-availability/ and https://docs.localstack.cloud/aws/developer-tools/snapshots/persistence/.

A worker-restart rehearsal restored the price job from a checkpoint on the shared Docker volume; both jobs resumed and the API returned prices. This is not a host-failure or data-loss recovery test. A demo-only market publisher now calls the original synthetic generator and sends its events directly to Kafka while Kinesis emulation remains unstable; the Kinesis path remains unverified.

An isolated LocalStack 3.4 stream probe showed a successful `PutItem` whose event was lost when the backing stream was still starting; a later write was captured. A preflight now checks a reserved, conditionally cleaned target-table probe through Streams, and the new consumer filters those probe events. Reconciliation remains mandatory before the history consumer can be trusted.

The historical consumer was tested in a disposable environment using a PostgreSQL-backed Iceberg catalog, emulated DynamoDB Streams and emulated S3. A duplicate decision and controlled consumer and PostgreSQL catalog restarts were exercised successfully. This was not an AWS S3 or host-restart test. At that point the live stream was unavailable and AWS role creation was denied; the later Kafka/S3 integration supersedes this attempt.

The architect selected Kafka as the decision-history log, while retaining LocalStack DynamoDB as the current-price store. An isolated Kafka-to-Iceberg test passed duplicate replay and controlled worker/PostgreSQL restarts. At that point the live engine publisher and real S3 writer still required end-to-end validation; the later cutover is described below. Kafka and DynamoDB writes are independent, and history begins only when the new publisher is activated.

A disposable full-graph rehearsal now confirms that the patched price engine can read synthetic inputs, generate current prices in an isolated DynamoDB, publish a decision to Kafka, and find the same decision ID in Iceberg on emulated S3. That isolated rehearsal did not validate the subsequent live cutover, AWS S3, full recovery, production load, or consistency between the two independent sinks.

The 2026-12-29 demo cutover restored the price job from a savepoint using a graph-preserving Kafka publisher, and a new decision ID was read from Iceberg on the real S3 bucket. IAM was provisioned through Terraform. A macOS LaunchAgent renews the one-hour role session automatically while the local user is logged in. A daily verified PostgreSQL backup now goes to S3 with a seven-day current-object retention policy. Full host recovery, off-host Flink/Kafka state, EC2 workload credentials and sustained load remain open.

Isolated recovery rehearsals covered a crash between Iceberg commit and Kafka offset update, consumer network loss, PostgreSQL and emulated S3 interruptions, Kafka retention-gap refusal, broker restart and replay, and restoration of a test PostgreSQL catalog against real S3. These do not replace a full host-loss restore or establish the remaining price-correctness and EC2 acceptance gates.

The architect selected PostgreSQL backups every 24 hours with seven days retention. A separate local LaunchAgent runs the backup check, the first scheduled-path copy was checksum-verified and restored against real S3, and Terraform configured a prefix-limited S3 lifecycle. The Mac must be logged in and Docker and valid AWS credentials available; lifecycle deletion and version cleanup are asynchronous.

The 2026-12-29 cold-rebuild rehearsal now restores from the verified S3 PostgreSQL backup, recreates CDC into a fresh Kafka broker, loads Flink configuration before replaying payments, regenerates prices for all 30 apartments, renders the English calendar, and writes a test decision to isolated Iceberg storage. The active UI also passes today's-price coverage for all 30 apartments. A payment replay topic and offset-aligned live mirror support the demo rebuild. This remains a manual local recovery rehearsal: Kafka, LocalStack and Flink state are not backed up off-host, so permanent Mac loss and the selected recovery point objective remain unresolved. EC2 preparation is not included in this cut.
