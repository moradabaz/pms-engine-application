# Strategy-trigger operations and acceptance

The platform Flink image is pms-platform-flink-history:0.5. Build with infra/flink/Dockerfile; never edit the reference checkout. The main graph is unchanged and the new keyed strategy state is additive. Current restore paths are in the [manifest](../reports/evidence/2027-01-02-strategy-trigger/recovery_manifest.json); verify them before use.

Use the staged start/stop in [on-demand operation](on-demand-demo.md), under the resource guard and temporary idle-sleep prevention. Preserve memory warning 75%/stop 80%, aggregate CPU hard stop 500%, and sustained limits. Inspect effective CPU caps; do not assume docker update --cpus 0 cleared them. Before sending test events, require connector AND task state RUNNING, both jobs fully RUNNING with completed checkpoints, healthy dependencies, and S3 writer readiness. HTTP 200 alone can return an UNASSIGNED connector during startup.

```sh
python3 tests/probes/pipeline_ready.py
python3 tests/live_rule_acceptance.py
python3 tests/live_discount_acceptance.py
```

These are mutating demo acceptance probes, not production health checks. They use APT-001 and an APT-002 control, retain strategy audit versions, and restore original parameters. The market warm-up occurs before the strategy-only observation and must reach a completed checkpoint before either baseline is taken. Financial rows and source ends must remain unchanged during the strategy-only window. Original Kafka strategy messages are replayed for duplicate/out-of-order validation; no invented configuration or cost event is used. If a resource stop interrupts cleanup, inspect the recorded pending_restore and restore parameters via the API only after safe readiness. Do not restart automatically around a guard trip.

Offline operator tests run in the final image, with the repository mounted read-only and network disabled; exact commands are in the [bitácora](../reports/2027-01-02-strategy-trigger-implementation.md). No monetary SQL updates or payment refresh may be introduced as a test fallback.

Pending price means inputs are missing/stale or the accepted strategy has not reached pricing. The worker preserves cost timestamps and the 48-hour cost watchdog horizon; its market default matches the API 300-second/30-second skew tolerances. If customizing freshness, pass a consistent policy to both API and Python worker. An upstream payment that never produced an enriched aggregate is not repaired by this trigger.

Stop both jobs with fresh savepoints and drain history before stopping services. Kafka stops before ZooKeeper. Preserve volumes. Remove the stopped temporary-credential history container, clear temporary runtime CPU limits by non-starting recreation, and end the guard/caffeinate process. Do not claim a healthy daemon from a successful UI request alone.
