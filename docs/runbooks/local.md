# Local operations

Current standard (2027-01-02): use [on-demand operation](on-demand-demo.md) and `scripts/demo-compose`. The tuned Flink memory budget and patched image `0.2` are now defaults. The old memory overlay is no longer required. Acceptance findings are recorded in [the current checklist](../architecture/rms-ui-checklist.md); earlier commands/findings below are historical and must not override its resource and recovery rules.


Before operating the connected pricing stack, complete the [price pipeline preflight](price-pipeline-preflight.md). It requires checking all services, Flink progress, Kafka lag, current-price freshness, S3 history progress and memory headroom before any restart or replay.

Steps 1–6 describe the base PMS stack only. For the connected pricing and real-S3 history deployment, consult [history recovery](history-recovery.md) before stopping or recreating services; the base-only commands do not restore the full demo.

Start the dashboard on demand, without starting reservation generation:

```sh
docker compose up --build -d --wait postgres api
```

Open `http://127.0.0.1:8090`, select a portfolio and open **Calendar**. To enable synthetic reservations and cancellations for a demo session, start that worker explicitly:

```sh
docker compose --profile reservation-simulator up --build -d --wait simulator
```

Inspect service status with `docker compose ps` and logs with `docker compose logs api postgres simulator`. Stop workers before the base services with `docker compose stop simulator api postgres`. Compose workers use `restart: "no"`: Docker Desktop will not relaunch them after a host restart, and a failed worker must be inspected before an operator starts it again. Re-run the preflight before starting the connected pricing stack.
5. Check applied migrations with `docker compose exec postgres psql -U pms -d pms -c 'TABLE pms_meta.migrations'`.
6. Run the API smoke tests with `python3 tests/smoke.py`. Run `npm ci` followed by `npm run test:ui` for the navigation and calendar DOM test. Tests create and cancel sample stays, strategies and manual overrides in the demo database.

The initial simulation runs once per database, recorded in `pms_meta.simulation_state`. Every later cycle chooses either a new synthetic reservation or a cancellation; only future confirmed simulated reservations are eligible for automatic cancellation. If a candidate conflicts with an existing stay, the simulator tries another interval. To suspend activity without losing data, use `docker compose stop simulator`; restart with `docker compose start simulator`. Recovery evidence and limits are documented in [history recovery](history-recovery.md).

## CDC test environment

Start the additional services using `docker compose -f compose.yml -f compose.cdc.yml --profile cdc up --build -d`. Inspect registration with `docker compose -f compose.yml -f compose.cdc.yml --profile cdc logs connect-init` and run `python3 tests/cdc_smoke.py` to exercise a synthetic booking and cancellation. The test publishes two events and leaves a cancelled reservation in the demo database. The connector uses a PostgreSQL replication slot; if the connector is stopped while writes continue, retained WAL can grow. Monitor slot lag and disk usage. The connected engine and its recovery limits are documented below.

## Experimental pricing overlay and observed recovery failure

For a fresh, isolated installation run `scripts/prepare_price_engine.sh`, build the base engine image and use the `compose.price-history.yml` overlay as described below. Do not recreate the running Flink cluster without savepoints and a restoration plan. This is experimental and must not be used for real prices. The initial cost and owner-commission fixtures are synthetic. Market generation runs once every 5 seconds for one of 30 target nights, so a full cycle takes at least 150 seconds; this is not the event-to-screen latency target.

Observed during the first integration rehearsal: the Kinesis emulation stopped responding under load. A LocalStack restart restored the Kinesis service but the previously visible S3 objects were no longer present, leaving the persistent Iceberg catalog pointing at missing metadata. The historical consumer was stopped to avoid restart loops. The cause of missing S3 data has not been established, and data recovery has not been demonstrated. Do not delete the Docker volumes or reset stream checkpoints as a recovery measure without first diagnosing the loss and deciding whether history can be discarded. The configured LocalStack persistence flag is not evidence that recovery works.

The upstream engine can drop events received before their configuration. Platform image 0.5 now directly triggers recalculation on strategy updates using cached aggregates; missing/stale inputs remain pending. See [strategy-trigger operation](strategy-trigger.md). The API withholds prices if their strategy or manual override differs from current PostgreSQL settings or if their decision/market timestamp is over five minutes old. This partial guard does not validate costs, reservations, event ordering, availability or correctness; ordered, versioned processing and conditional writes remain open. The health endpoint currently checks PostgreSQL and configuration, not end-to-end price freshness.

For checks, run `python3 scripts/verify_demo_geography.py`, `python3 tests/pricing_integration.py`, and `docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml --profile cdc --profile engine exec -T api python - < tests/test_pricing_guard.py`. The pricing smoke test requires currently available prices and at least one completed market window; it does not prove correctness or recovery. Monitor `docker compose ... ps`, Flink job status, Kinesis connectivity, Kafka lag, S3/catalog consistency and retained PostgreSQL WAL.

After the observed loss, both Flink jobs were cancelled and resubmitted with new consumer groups for an experimental state rebuild. Their checkpoints now use a shared Docker volume at `/checkpoints` rather than the LocalStack S3 bucket. This keeps checkpoints independent of that specific emulated S3 failure, but it does not provide production durability or prove restart recovery. Kafka history was not deleted; due to cross-topic ordering and the upstream drop-on-missing-configuration behavior, replay is not yet a guaranteed complete rebuild. The previous historical catalog volume was retained, but its missing S3 objects have not been restored.

A later recovery attempt reproduced another failure: the emulated Kinesis subprocess exited with `JavaScript heap out of memory`, even after reducing the market event rate to one target night per five seconds. The market ingestor and Kinesis-to-Kafka bridge were stopped to prevent a restart loop. Without these producers, no fresh market events arrive and the API eventually withholds old prices. Diagnose or replace the Kinesis emulation before resuming the live demo; do not interpret a running Flink job as proof of end-to-end availability.

The direct `market-kafka-simulator` is opt-in under the separate `market-simulator` profile. It calls the original market generator and publishes synthetic events directly to the existing Kafka market topic. This bypasses the failing Kinesis emulation and is not a Kinesis recovery test. The regular LocalStack engine starts only S3 and DynamoDB services; the experimental Kinesis path additionally requires `compose.kinesis.yml` with the separate `kinesis` profile. Do not start it alongside the direct simulator because that would duplicate market events. The history consumer subsequently moved to Kafka and real S3 as described below.

A limited recovery rehearsal restarted the Flink task manager after both jobs completed checkpoints. The price job log recorded restoration from checkpoint 4 on the shared volume, both jobs returned to `RUNNING`, and the pricing API again returned recommendations. This verifies one worker-restart scenario only; it does not verify a job-manager/host restart, full replay, correctness under out-of-order writes, LocalStack persistence or Iceberg recovery.

A real AWS S3 bucket and scoped IAM role are active in the personal account in `eu-west-1`. The writer runs with one-hour temporary STS credentials, visible to local Docker administrators until its container is removed. Never publish `docker compose config` or diagnostics containing interpolated credentials. The macOS LaunchAgent renews credentials automatically while the user is logged in; see `history-recovery.md`.

An isolated LocalStack 3.4 probe uncovered a startup race: an immediate DynamoDB `PutItem` succeeded while the backing stream was not yet ACTIVE, but its event never appeared in DynamoDB Streams. A second write after the backing stream became active was visible. A table-level `describe-table` health check therefore does not prove that the stream is ready or that prior writes were captured. A launcher preflight now conditionally creates a reserved temporary key in the target price table, verifies that exact key and token arrive on its stream, then conditionally deletes only its own key. The experimental Streams consumer filters those marked probe events from Iceberg while still advancing its shard checkpoint; the active Kafka consumer does not use this stream. The check is restricted to local emulator endpoints. It fails closed if the target stream is missing. A passing probe does not detect previously lost events or replace reconciliation; the current target stream remains broken.

## Experimental real-S3 catalog and tests

The real-S3 overlay uses the existing consumer with a PostgreSQL-backed Iceberg SQL catalog in the `iceberg_catalog` schema. Migration 009 creates the empty schema; the consumer creates the catalog tables on first successful startup. A point-in-time PostgreSQL dump was restored against real S3; daily verified PostgreSQL backups are now scheduled, while complete host restore remains open. The previous SQLite catalog and its Docker volume remain untouched. This local setup uses development database access; production requires a separate least-privilege role and encrypted connections.

`scripts/prepare_price_engine.sh` installs the platform-pinned `infra/engine/uv.lock` into the pinned engine checkout, refusing to overwrite a different lockfile. The upstream checkout ignores that file. Build the history image with Docker Compose using non-secret placeholder values, or run the history launcher after setting `PMS_ICEBERG_CATALOG_URL` in the environment. The launcher can build with placeholders or reuse the local image, and checks Kafka and PostgreSQL before requesting temporary AWS credentials. Container configuration exposes environment variables to local Docker administrators until the container is removed. IAM access and the Kafka publisher are active in the local demo.

The disposable integration rehearsal `python3 tests/history_e2e.py` runs against a separate PostgreSQL and LocalStack instance, with no AWS calls. It checks a target-table probe is filtered from Iceberg, a stream event becomes an Iceberg row, a duplicate decision does not add a row, and decisions continue after controlled consumer and PostgreSQL catalog restarts. It requires the demo stack and synthetic source data, the pinned engine checkout, the Docker image `pms-platform-history:0.2`, and Docker access. It does not test a LocalStack/host restart, S3 real, historical completeness, or continuous operation under load.

## Kafka history experiment

The selected path is Flink → Kafka → Iceberg in S3, with LocalStack DynamoDB serving current prices independently. `python3 tests/kafka_history_e2e.py` runs a disposable Kafka/S3/PostgreSQL rehearsal using the demo network; it cleans up only its own resources. It validates replay of one decision ID and controlled consumer and catalog restarts, not AWS S3 or host loss. The previous Streams test is a separate historical experiment and does not establish health of the new path.

History offsets reside in `iceberg_catalog.price_history_offsets`; the worker fails closed if Kafka retention has removed its expected offset. The PostgreSQL catalog and S3 data must be backed up together. A finite Kafka log cannot cover an unlimited outage. A deleted and recreated topic can evade the offset test. No exactly-once or cross-sink guarantee exists. The new history starts when the Kafka publisher is enabled, and old missing objects are not recovered.

The producer image is prepared by building the standard Flink image from the pinned checkout first, then building it with `compose.price-history.yml`. On 2026-12-30 the JobManager, TaskManager and submitter were switched to `pms-platform-flink-history:0.1`; both jobs were restored from fresh savepoints. Keep this overlay for subsequent runs. Before restarting Flink, take and verify savepoints for both jobs and explicitly restore them: the submit script does not automatically restore state. The topic creation script defines one partition and a maximum retention of 24 hours or 2 GiB, whichever is reached first. At high throughput 2 GiB can be reached much sooner than 24 hours. An existing topic's configuration is not updated by `--if-not-exists`; inspect it explicitly. These limits are a temporary recovery buffer, not a capacity or availability guarantee.

The full-graph rehearsal `python3 tests/full_engine_history_e2e.py` reads existing synthetic input topics, replays payment events into its own temporary topic, and writes to its own disposable DynamoDB, Kafka history topic, PostgreSQL and S3. It checks that a Kafka decision ID appears in Iceberg and that DynamoDB contains current prices. The temporary Flink job is stopped before the Iceberg worker starts to reduce peak memory. It does not modify existing input topics or use AWS, and does not prove cross-sink atomicity, host recovery or production capacity. It requires the demo stack and the patched Flink and history images.

The API apartment chart uses a separate PostgreSQL projection of `price-decision-events.v1`; the same Kafka topic feeds Iceberg/S3 for cold analysis. The UI projection writes by `decision_id` and commits Kafka offsets after PostgreSQL commits. The cold writer defaults to a five-second batch flush and records its acknowledged offset in `iceberg_catalog.price_history_offsets`; compare that offset with Kafka's log end to confirm it has caught up. Kafka is a bounded recovery buffer (24 hours or 2 GiB), while S3/Iceberg is the cold archive. Five-minute market windows remain in DynamoDB and PMS booking/cost events remain in PostgreSQL for now; those datasets still need cold exports before dbt/MetricFlow can cover full performance metrics.

On 2026-12-30 the retained Kafka beginning had advanced beyond the previous S3 consumer checkpoint. The old checkpoint was preserved. A new named consumer `pms-price-history-cold-v2` was started explicitly at the retained beginning, and the 930 current DynamoDB decisions were validated and published as the initial snapshot. To repeat the dry-run, while `lakehouse-consumer` is active, run `docker exec pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python /scripts/backfill_price_decisions_to_kafka.py`; to publish, add `--publish`. This backfill is idempotent downstream by `decision_id`, but it is one current row per apartment/night, not a reconstruction of past changes. The worker persisted 930 decisions to Iceberg/S3 and its offset reached 157148. On that run the UI endpoint returned the seeded APT-001 point for 2027-01-28.

The initial S3 seed did not prove a live pricing event. At that validation, market inputs and both Flink jobs were running, but the final price-decision sink had emitted zero records after restoration; the retained DynamoDB items were stale. The live output was later recovered with a fresh price-job group and configuration-first payment replay. See the [pricing recovery post-mortem](../postmortems/2026-12-30-live-pricing-recovery.md). The 2026-12-30 cold-history validation used the `pms-price-history-cold-v2` consumer name and `--allow-retained-start`; keep these same options on session renewal so the old checkpoint is not reused.

### Manual renewal fallback

If automatic renewal is disabled or fails, from the repository root, run the launcher below. It checks Kafka and PostgreSQL, obtains another one-hour role session using the host's `personal` profile, and recreates only the history container. Kafka buffers while it restarts. This is a manual fallback, not a production credential strategy.

```sh
PMS_ICEBERG_CATALOG_URL='postgresql+psycopg://pms:local-demo-only@postgres:5432/pms?options=-csearch_path%3Diceberg_catalog' \
python3 scripts/start_aws_history.py --profile personal \
  --bucket pms-demo-history-20261228105830889900000001 \
  --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build \
  --consumer-name pms-price-history-cold-v2 --allow-retained-start
```

After renewing, confirm new `History batch persisted` messages in `docker logs pms-engine-application-lakehouse-consumer-1` and compare the Kafka end offset with `iceberg_catalog.price_history_offsets.next_offset`. If Kafka retention removes unconsumed events the worker fails closed and manual reconciliation is required. The role and IAM setup are managed by Terraform in the local, ignored state file.

The 2026-12-29 cutover: original price job `da2a36f884fa6dab89ac961bec4eb92b` was stopped with savepoint `file:/checkpoints/savepoints/savepoint-da2a36-b4e8b5ba714f`; the patched price job was restored as `70b7fdeeaa68d85f24df999e3456c3a1`. Market-pulse savepoint `file:/checkpoints/savepoints/savepoint-19d9c4-80396a612103` was taken before replacing the TaskManager; the market job recovered from its checkpoint. Flink savepoints and Kafka data reside on local Docker volumes, not in AWS. A branch-based Kafka sink could not restore the old state and must not be used for cutover.
