# PMS Engine Application

An in-progress property management demo. The current application stores apartments and reservations in PostgreSQL, simulates guest activity and shows a calendar based on the approved product mockup. Pricing engine integration is experimental; missing or known-stale recommendations are marked as pending.

## Run locally

With Docker and Docker Compose installed:

```sh
docker compose up --build -d --wait
```

Open http://127.0.0.1:8090. The demo has two portfolios and 30 named apartments across Eixample, Gràcia, Centro and Chamberí. Their coordinates are distinct synthetic approximations, not verified property addresses. The reservation simulator creates an initial set of stays and then creates or cancels simulated stays approximately every 30 seconds. Simulated reservation amounts are generated sample values; they are not yet derived from pricing recommendations. The simulator never automatically cancels manual reservations.

The portfolio selector is a demo convenience, not authentication. The application binds to localhost and uses public development credentials. Do not expose this setup to the internet.

```sh
docker compose logs -f simulator
docker compose stop
```

Data persists in a Docker volume. Migrations run at startup with a concurrency lock and checksum verification. Add a new migration instead of editing one already applied. Deleting the volume deletes the data.

## Current status

- Implemented: versioned migrations, portfolio and apartment catalogue, initial demo data, random reservations and cancellations, booking and cancellation API, overlap protection, a calendar based on the approved mockup, versioned pricing strategy writes, manual overrides with an audit table, a Debezium-to-Kafka reservation adapter, and an optional DynamoDB read path.
- Experimental: Flink, LocalStack, current prices and five-minute segment market windows run in the full overlay. The Streams-to-S3/Iceberg consumer wrote initial data but failed recovery after LocalStack restart and is currently stopped. Full rule propagation, profitability reporting, reliable history, operational safeguards, Terraform and EC2 rehearsal remain incomplete. AI is a placeholder.
- Capacity and latency numbers are design goals, not measured results. dbt, MetricFlow and AI are scheduled for a later phase.

The CDC stack is optional during development. Start it with `docker compose -f compose.yml -f compose.cdc.yml --profile cdc up --build -d` and run `python3 tests/cdc_smoke.py` to check a reservation and cancellation through Kafka. Keep its connector running while PostgreSQL writes continue, or monitor the replication slot and retained WAL.

See the [architecture and scaling targets](docs/architecture/scalability.md), [delivery plan](docs/architecture/plan.md), [data ownership decision](docs/adr/0001-data-ownership.md) and [local runbook](docs/runbooks/local.md).

## Experimental price-engine integration

The engine overlay is under active integration and is not yet a completed end-to-end demo. Fetch its pinned source with `scripts/prepare_price_engine.sh`, then run `docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml --profile cdc --profile engine up -d`. The first run may build large images. The monthly costs in migration 007 are synthetic, not actual manager costs. Startup ordering, price coverage, strategy propagation and recovery still require verification. A LocalStack restart led to missing S3 objects and an unusable Iceberg catalog; see the local runbook before attempting recovery.

To check the synthetic locations against published district polygons, run `python3 scripts/verify_demo_geography.py` with the API running and network access. Barcelona polygons are derived from municipal shapefiles (2020); the Madrid polygon set is a third-party historical dataset (2013), not a direct official-boundary validation. These are approximate demonstration points, not property addresses.

The local overlay keeps Flink checkpoints in a shared Docker volume after an S3 recovery failure; this is a demo mitigation, not a production checkpoint or backup design. See the runbook for observed data loss and remaining recovery risks.

For the current local experiment, synthetic market events are published directly to Kafka using the upstream generator. This temporarily bypasses the failed Kinesis emulator; it does not demonstrate Kinesis recovery. Do not start the optional `kinesis` profile alongside the default market simulator.
