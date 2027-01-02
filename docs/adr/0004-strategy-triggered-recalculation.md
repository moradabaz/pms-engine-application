# ADR 0004: strategy changes trigger price recalculation

Status: implemented and verified in the bounded demo on 2027-01-02; platform image 0.5.

## Problem

A strategy CDC update reaches Flink but only updates broadcast configuration. Existing enriched cost state retains its prior strategy until a cost event emits it again. A market event therefore does not reliably apply the new strategy; the API withholds the mismatched decision.

## Decision

Make strategy changes a direct per-apartment recalculation trigger. PostgreSQL remains the source of truth. Combine a newly accepted strategy version with available costs, emit updated enrichment and recalculate known nights from available market state. Do not generate synthetic payment/cost changes. Missing or stale input keeps the recommendation pending; do not rejuvenate market or cost timestamps. Ignore duplicate or older strategy versions so outputs cannot regress.

Implement in the platform integration without editing/pushing the pms-price-engine reference checkout. Review operator identity, keyed/broadcast state and savepoint migration before deploying a changed graph. Keep the API version/freshness guard.

## Acceptance

- A strategy-only change recalculates known nights within 30 seconds without any new cost or market event.
- Duplicates and out-of-order strategy updates cannot regress versions.
- Missing costs or current market input produce pending state rather than invented/current-looking prices.
- Existing cost semantics, safeguards, manual overrides and apartment/manager isolation remain valid.
- Savepoint recovery/migration and resource use are measured under a controlled rollout.

## Trade-offs and sequence

This changes event flow and may require state migration; it is more work than a synthetic cost update but preserves accounting semantics. Periodic recomputation adds idle work; a separate service adds unnecessary operational complexity for this demo.

First validate the Kafka-client idle CPU correction with the existing graph. Then implement and validate the strategy trigger so resource changes can be attributed. Acceptance of this decision does not mean its implementation or migration has been completed.


## Implementation and evidence

The final implementation preserves the operator graph. Stage A emits an accepted PricingStrategyRow on its existing output; the next stage is already keyed by apartment_id and already caches CostAggregate. An additive manager-pricing-strategy ValueState fences versions and combines a strategy with that cached aggregate. No financial row/event is manufactured. Missing/stale costs remain pending; cost-side fan-out skips stale/future blended market input. Costs retain their timestamps and watchdog deadline.

```mermaid
flowchart LR
    PG[PMS pricing strategies] --> CDC[Debezium / existing strategy topic]
    CDC --> A[Existing Stage A broadcast]
    C[Existing enriched costs] --> A
    A -->|Aggregate or accepted strategy trigger| B[Existing apartment-keyed stage]
    S[(Cached aggregate + highest strategy)] <--> B
    B --> E[Existing enrichment stages]
    E --> P[Price known nights using current market]
    P --> D[DynamoDB / guarded API]
    P --> K[Kafka history / S3 Bronze]
```

Both existing and populated new state restored without discarded operators. Final-image strategy-only API latency was 5.576 seconds; discount-only latency 5.006 seconds. Payments and financial inputs were unchanged; duplicate/older versions and the control apartment passed. Sixty-four offline operator tests passed. Original values were restored as audit version 19; services ended stopped with fresh savepoints.

See the [full bitácora](../reports/2027-01-02-strategy-trigger-implementation.md) for commands, failed/interrupted trials, resource samples, state paths and limitations. The short demo result does not establish cross-sink atomicity, arbitrary cold-start ordering or production capacity.
