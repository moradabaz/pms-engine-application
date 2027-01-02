# Experimental Flink memory profile

Opt-in profile under evaluation; measured results are in [the investigation log](../reports/2027-01-01-flink-memory-investigation.md). Keep `compose.price-history.yml` and append `compose.flink-memory-experiment.yml` when operating the experimental TaskManager. Omitting the experiment overlay during a later `up` can recreate it with the original budget.

The overlay sets framework heap 128 MiB plus task heap 384 MiB (512 MiB total), managed memory 512 MiB and network memory 96 MiB. Flink derives total process memory 1728 MiB. Docker limit remains 3 GiB; the difference provides headroom for observed Python/native consumption, not an assurance of a hard component limit.

Before a recreation, stop synthetic producers and save active jobs with `flink stop -p file:///checkpoints/<unique-directory> <job-id> -m flink-jobmanager:8081`. Preserve the returned paths. Create new savepoints for subsequent changes rather than reusing the historical paths below and replaying old state.

To restore the current experiment after a controlled maintenance interruption, use the same Compose files and the fresh savepoint paths:

```sh
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  -f compose.price-history.yml -f compose.flink-memory-experiment.yml \
  --profile cdc --profile engine up -d --no-deps flink-taskmanager

docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  -f compose.price-history.yml -f compose.flink-memory-experiment.yml \
  --profile cdc --profile engine run --rm --no-deps \
  -e FLINK_JOB_RESTORE_SAVEPOINT=<fresh-price-savepoint> \
  -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=<fresh-market-savepoint> flink-submit
```

Start load only after both jobs are running and their checkpoints advance. Monitor every 10 seconds; stop the test generator at 80% TaskManager memory, on missing metrics, or job failure. Investigate sustained CPU escalation as well. The producer for this test is named `pms-memory-test-market` and is stopped with `docker stop --timeout 5 pms-memory-test-market`.

Rollback: stop load, save both jobs, recreate TaskManager using the same Compose files except the experimental overlay, then restore both jobs using the patched submit image and fresh savepoints. The previous configuration exceeded 80% with both jobs; if rollback is necessary, leave the metrics job paused after its savepoint and run the price job alone until capacity is addressed. Never reset Kafka offsets or delete checkpoint volumes as a memory fix.
