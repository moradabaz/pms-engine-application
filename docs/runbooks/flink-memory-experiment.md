# Flink memory profile: promoted to demo default

The accepted profile is now defined directly in `compose.engine.yml`: Docker limit 3 GiB; two slots; JVM heap 512 MiB (128 framework + 384 task); managed memory 512 MiB; network 96 MiB. Derived process memory is 1728 MiB. The patched platform image and matching submitter are also the normal engine defaults.

`compose.flink-memory-experiment.yml` is retained only for command compatibility. Removing that overlay no longer rolls back the memory settings. Any new adjustment requires a separate explicit configuration change, current savepoints and another resource-guarded validation.

The evidence remains in [the investigation](../reports/2027-01-01-flink-memory-investigation.md) and [the longer trial](../reports/2027-01-01-flink-memory-soak.md). The architect accepted the roughly 25-minute observed demo trial; it was interrupted by host sleep/S3 time validation, not a recorded memory threshold crossing.

Use [the on-demand runbook](on-demand-demo.md) for controlled startup, shutdown and current resource limits. The profile does not validate production capacity or eliminate the Python/native memory contribution.
