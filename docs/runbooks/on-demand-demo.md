Latest strategy implementation: image **0.5** adds direct strategy triggers and preserves cost freshness deadlines. Existing and populated new savepoints restored successfully. Use the latest [strategy recovery manifest](../reports/evidence/2027-01-02-strategy-trigger/recovery_manifest.json) and [operating notes](strategy-trigger.md); older Kafka-client-only measurements below remain historical.

# On-demand demo operation

The standard engine configuration now includes the accepted memory budget and the patched `pms-platform-flink-history:0.5` image for JobManager, TaskManager and submitter. The 0.3 Flink and 0.2 history/mirror image recipes pin kafka-python 2.2.15 to remove the known producer idle busy loop. These images were built and verified in the 2027-01-02 controlled run; the projector uses its own 0.1 image with client 2.2.17. See the latest evidence below. No memory overlay is required. `compose.flink-memory-experiment.yml` remains compatible for old commands but adds no different settings.

Use `scripts/demo-compose` for the canonical local Compose files. It enables service profiles, but services must still be started explicitly. Real-S3 history is started separately with `scripts/start_aws_history.py`; do not include AWS credentials in command lines, logs or source files.

## Existing installation: controlled stop

1. Start the resource monitor and record current health, Kafka earliest/end offsets, history progress and checkpoint state.
2. Stop synthetic producers and the payment mirror:

```sh
scripts/demo-compose stop --timeout 15 market-kafka-simulator simulator payment-replay-mirror
```

3. Use current job IDs from `/jobs/overview` to save and suspend each running job. Do not copy IDs or old paths from a previous test:

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink stop \
  -p file:///checkpoints/<unique-price-directory> <price-job-id> -m flink-jobmanager:8081
docker exec pms-engine-application-flink-jobmanager-1 flink stop \
  -p file:///checkpoints/<unique-market-directory> <market-job-id> -m flink-jobmanager:8081
```

Record the two returned paths. Wait for the Bronze checkpoint and UI projection to catch up with Kafka before stopping writers. Preserve all volumes.

4. Stop the S3 writer, projector, API, Connect and Flink services. During planned TaskManager maintenance, suspend only its resource monitor after producers are stopped, then rearm before adding load.
5. Stop Kafka with a full graceful interval **before** stopping ZooKeeper:

```sh
scripts/demo-compose stop --timeout 60 kafka
scripts/demo-compose stop --timeout 30 zookeeper
scripts/demo-compose stop --timeout 30 postgres localstack
```

An earlier five-second simultaneous stop led to Kafka `NodeExists` on restart because its prior ephemeral ZooKeeper registration had not expired. Do not delete the registration or broker metadata. Inspect logs, allow session expiration and retry Kafka startup if that specific error occurs. The canonical Kafka service now declares a 60-second stop grace period.

## Existing installation: controlled start

Start dependencies in stages. The 2027-01-02 attempt exceeded 500% CPU when TaskManager and Connect started together, so do not start those JVMs together. For these existing stopped/created containers, the successful retry first applied temporary one-core startup limits (under the full-stack resource guard):

```sh
docker update --cpus 1 pms-engine-application-kafka-1 \
  pms-engine-application-kafka-connect-1 \
  pms-engine-application-flink-taskmanager-1 \
  pms-engine-application-flink-jobmanager-1
```

This existing-installation command requires those containers to exist. It does not configure a fresh installation. Verify the limits with inspect; do not infer them from command success alone. Start sequentially:

```sh
scripts/demo-compose up -d --no-deps --wait postgres zookeeper localstack
scripts/demo-compose up -d --no-deps --wait kafka
scripts/demo-compose up -d --no-deps --wait api flink-jobmanager
scripts/demo-compose up -d --no-deps kafka-connect
docker exec pms-engine-application-kafka-connect-1 curl --retry 20 \
  --retry-connrefused --retry-delay 2 --max-time 3 -sf http://localhost:8083/connectors
scripts/demo-compose up -d --no-deps flink-taskmanager
scripts/demo-compose run --rm --no-deps \
  -e FLINK_JOB_RESTORE_SAVEPOINT=<fresh-price-savepoint-path> \
  -e MARKET_PULSE_JOB_RESTORE_SAVEPOINT=<fresh-market-savepoint-path> flink-submit
```

Validate both jobs RUNNING, fresh completed checkpoints, correct derived memory and Connect status. Start mirror and projection; start S3 using the scoped-role launcher in [Bronze history](bronze-history.md). Confirm offsets are within retention before enabling simulation:

```sh
scripts/demo-compose up -d --no-deps payment-replay-mirror price-history-projector
# Keep simulators stopped until CPU limits, lag and idle resources are checked.
```

After both jobs and recovery checkpoints are healthy, lift the temporary startup restriction before measuring idle or enabling load. In the verified Docker Desktop run, `docker update --cpus 0` returned success without clearing NanoCpus. Giving each JVM access to all CPUs available to the VM was effective and cannot mask a one-core busy loop:

```sh
demo_vm_cpus=$(docker info --format '{{.NCPU}}')
docker update --cpus "$demo_vm_cpus" pms-engine-application-kafka-1 \
  pms-engine-application-kafka-connect-1 \
  pms-engine-application-flink-taskmanager-1 \
  pms-engine-application-flink-jobmanager-1
```

Inspect effective quotas and preserve the original resource thresholds. After the eventual orderly stop, remove the temporary limits by recreating only the stopped JVM containers without starting them:

```sh
scripts/demo-compose up --no-start --no-deps --no-build --force-recreate \
  kafka kafka-connect flink-taskmanager flink-jobmanager
```

This preserves the volumes and must follow successful savepoints and shutdown. Latest tested paths are in the [recovery manifest](../reports/evidence/2027-01-02-idle-cpu/recovery_manifest.json); verify the paths before use.

Only after the resource/lag checks pass, enable simulation explicitly if needed:

```sh
scripts/demo-compose up -d --no-deps market-kafka-simulator simulator
```

The simulator is explicit/on-demand. A 15-minute average needs three new contiguous five-minute windows carrying `sample_size_total`. Until they are available, the UI shows an unavailable value. Normal cadence is by market segment, not exactly four apartments. One target night is emitted per tick; lower-cadence nights may become stale and are deliberately withheld by the API.

## Resource monitoring

Use a new stop-file path for each run, or remove only your own completed run's flag before starting:

```sh
caffeinate -i python3 scripts/monitor_demo_resources.py \
  --report docs/reports/<run-log>.md --seconds 1800 \
  --stop-file /tmp/<unique-monitor-stop-file>
```

The report must exist first. A 75% TaskManager reading emits a warning. At 80% memory, missing TaskManager metrics, CPU 500% combined or 400% over three samples, the monitor stops only this project's producers and writes a `.tripped` marker. Investigate before restarting load. Creating the specified stop file ends normal monitoring; it does not stop the stack. The current thresholds do not size an EC2 instance or establish production capacity.

## Clean builds

Prepare the pinned reference source with `scripts/prepare_price_engine.sh`. Build `pms-flink-pyflink:2.3.0` from `vendor/pms-price-engine/streaming/flink-jobs/Dockerfile` using the vendor repository as context, then build `scripts/demo-compose build flink-jobmanager`. The platform layer adds Kafka history publishing and market-window weight fields without modifying the reference checkout. Build the application/Connect images and the history image using their documented build contexts before a fresh installation. The existing-installation start above is a recovery path, not a substitute for initial migration/seeding.


## Kafka client corrections and controlled idle evidence

The projector now selects Dockerfile target `projector`, tagged `pms-platform-projector:0.1`, which overrides kafka-python to 2.2.17 for coordinator reconnection. The default final `app` target keeps the API and reservation simulator on their existing 2.2.15 requirements. Mirror/history 0.2 and Flink 0.3 use 2.2.15. The 2027-01-02 run built and inspected these tags, restored both jobs, reconciled history and ended with all services stopped. Future builds still require effective-version inspection.

The [CPU investigation](../reports/2027-01-02-idle-cpu-investigation.md) records offline tests, negative controls and a 341.8-second drained idle run: TaskManager/mirror/projector mean CPU 5.41%/0.27%/1.16%, max TaskManager memory 60.79%. Forced coordinator disconnect, host sleep and sustained load remain separate checks. The archived full-stack experiment guard stops at 80% memory, 500% CPU immediately, or sustained CPU thresholds; the older monitor shown above only stops producers and is insufficient as the sole guard against idle consumer CPU. Generalizing the full-stack guard for routine operation remains a checklist item.
