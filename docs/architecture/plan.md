# Initial delivery plan

Status: initial scope approved by the architect; implementation in progress. The `pms-engine-application` remote was empty when cloned. The demo has two portfolios, 30 apartments and a 30-night pricing horizon.

1. Prepare the application repository, record source revisions, add architecture decisions, runbooks, tests and reproducible startup.
2. Adapt existing migrations to `pms` ownership, preserve `public.apartment_market_segments`, define common identifiers and versioned event contracts. Test migrations on clean and existing databases.
3. Implement portfolio, calendar, reservation, cost, strategy and override operations. Confirm reservations atomically with overlap protection. Keep agreed rates and audit parameter changes.
4. Integrate Debezium, Kafka, the market simulator, the pricing Flink job and DynamoDB. Convert `pms.reservation` changes to the engine contract. Integrate `market-pulse-job` and its three window tables. Test replay, restart, expiry and monotonic writes.
5. Deliver the manager UI: apartments, portfolio average by selected night, calendar, reservations, strategies and overrides. Add segment market prices and per-apartment booking and cancellation windows. Show scope, window, update time and missing data.
6. Materialize price history from DynamoDB Streams into S3/Iceberg. Document retention and recovery limits.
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

An isolated LocalStack 3.4 stream probe showed a successful `PutItem` whose event was lost when the backing stream was still starting; a later write was captured. A real end-to-end stream readiness gate and reconciliation remain mandatory before the history consumer can be trusted.
