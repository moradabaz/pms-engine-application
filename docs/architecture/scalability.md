# PMS architecture and scalability targets

The architect approved these demo and initial production design targets and the proposed safeguards. They are hypotheses to test, not measured capacity or a production readiness claim.

```mermaid
flowchart LR
    UI[Manager UI] <--> API[PMS API]
    API <--> PG[(PMS PostgreSQL)]
    API --> DDB[(DynamoDB)]
    PG --> CDC[Debezium]
    CDC --> K[Kafka]
    Market[Market simulator] --> K
    K --> Flink[Pricing engine in Flink]
    Flink --> DDB
    Flink -->|Price decision log| K
    K --> Consumer[History consumer]
    Consumer --> S3[(S3 / Iceberg)]
    Consumer <--> PG
```

PostgreSQL owns availability, reservations, agreed rates, costs, strategies and overrides. Debezium captures `pms.reservation`; an adapter emits the engine contract. DynamoDB stores current recommendations by apartment and night. The calendar combines both sources and identifies pending or stale prices. The manager may override a price below the calculated minimum; the UI must identify the exception and retain its author and date.

| Target | Interview demo | Initial production design |
| --- | ---: | ---: |
| Active apartments | 30 in 2 portfolios | 1,000 across portfolios |
| Largest market segment | 15 apartments | 200 apartments |
| Future nights per apartment | 30 | 60 |
| Possible current prices | 900 | 60,000 |
| Individual price visible, p95 | ≤ 5 seconds | ≤ 30 seconds |
| Complete segment rule recalculation, p95 | ≤ 30 seconds | ≤ 2 minutes |

Measure from the committed PostgreSQL change or incoming market event until the corresponding version is visible in an open calendar. For a segment update, measure full coverage of affected prices. Record failures and pending prices separately. The existing market simulator emits one target date per cycle, so an individual date's market refresh frequency differs from event-to-screen latency.

## Traffic and recovery safeguards

- Page before querying prices, initially at most 10 apartments and 31 nights per request. Refresh visible views only, use backoff on retries, rate-limit per manager with `429` and retry timing, and reserve database connections for booking operations.
- Kafka buffers temporary bursts of bookings, rules and market signals. Preserve ordering by entity and all reservation changes. Coalesce superseded market updates only where their semantics permit it. Bound concurrent work and use backoff.
- Keep confirmed availability and agreed rates in PostgreSQL during pricing delays. Mark pending or stale prices. Add monotonic versions for reservations and price decisions and conditional DynamoDB writes; the existing engine sink does not currently enforce this.
- Monitor age of pending work, time to visible price, Kafka lag, retained PostgreSQL WAL, DynamoDB throttling, per-segment coverage and booking latency.
- The current engine keeps at most 500 apartments per market segment and evicts the oldest entry above that limit. An additional Flink worker alone does not split a single segment key. Test a 501-apartment segment and decide how to repartition before exceeding the limit.
- Test expiry and edits of rules without relying on a new market event, replays and out-of-order cancellation, tenant and period allocation of costs, and manual exceptions below the calculated floor.
- Price decisions are written to Kafka and consumed into S3/Iceberg; DynamoDB stores current prices. The Kafka topic is limited by both time and size, and the two writes are not atomic. Outages exceeding retained offsets require reconciliation; scaling and longer-term durability remain open.
- Run a normal-load test, a concentrated burst and a restart with backlog. Measure screen latency, booking latency, coverage, recovery time, CPU, memory and disk before sizing EC2. Concurrency, event rates and recovery objectives for initial production remain to be decided.

The current Kafka price-history partitioning, retention budget, observed producer/sink rates, scaling options and pending architect decisions are recorded in [ADR 0003](../adr/0003-kafka-history-backpressure-and-scaling.md).
