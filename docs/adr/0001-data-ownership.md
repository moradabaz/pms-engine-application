# ADR 0001 · Data ownership

Status: accepted for the initial delivery; integration in progress.

PostgreSQL owns portfolios, apartments, reservations, owners, contracts, costs, strategies and manual overrides. Manager-owned tables live in `pms`. The engine's market segment dimension remains in `public.apartment_market_segments`. The apartment identifier is shared between components.

`pms.reservation` is the only reservation source. The CDC adapter maps `reservation_id` to `booking_id`, removes PMS-specific fields and emits the engine's `booking.v1` contract to Kafka. A smoke test exercises insert and cancellation; out-of-order replay protection still requires engine changes. There is no separate `bookings` table. A PostgreSQL exclusion constraint prevents overlapping confirmed stays, including concurrent writes. A cancellation retains the agreed revenue and releases the nights.

Initial definitions for costs, contracts, strategies and market segments were adapted from the `CREATE TABLE` statements in `pms-price-engine`, revision `f7c6ccb33f932273c257991885ff7586e62909a3`. The reservation model and overlap protection were informed by `pms-semantic-layer`, revision `b9bb6ab2d13f28b9cd3817baa6898278427c404c`. Schemas and keys were changed, so the original migrations and scripts cannot be run without adaptation. Changes are maintained as new versioned migrations.

The DynamoDB read path is optional during development. Full integration must distinguish pending, stale and valid prices using verifiable versions and timestamps. A configured endpoint alone does not demonstrate connectivity or freshness.
