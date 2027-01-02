# History credentials and recovery

## Scope

The local demo writes price decisions to Kafka and Iceberg files in the personal AWS S3 bucket. PostgreSQL holds the Iceberg SQL catalog and Kafka offsets. The live source of the current price is LocalStack DynamoDB. S3 objects without their matching PostgreSQL catalog are not a usable restored warehouse. Local Kafka, PostgreSQL and Flink checkpoint volumes are on the Mac; they are not an off-host backup.

## Automatic local credentials

The user LaunchAgent `com.pms.demo.history-renewal` is installed in `~/Library/LaunchAgents`. It checks every five minutes and obtains a one-hour STS session through AWS profile `personal` and the scoped `pms-demo-history-writer` role only while the consumer is already running and its session is missing or has no more than 20 minutes remaining. A stopped or absent consumer stays stopped; start it explicitly with `scripts/start_aws_history.py` or the documented renewal command. Kafka buffers during a credential refresh. The program does not save credentials in the LaunchAgent plist or logs. Temporary session credentials are visible to local Docker administrators through the consumer's environment.

This works while the user is logged in and Docker Desktop, AWS, network access and valid source-profile credentials are available. It retries on the next scheduled check after an error; it is not an alerting system, does not automatically repair expired source credentials, and does not apply to EC2. On EC2 use an instance profile and a refreshable AWS provider chain instead.

Check the scheduled job and its logs:

```sh
launchctl print gui/$(id -u)/com.pms.demo.history-renewal
tail -30 /private/tmp/pms-demo-history-renewal.log
tail -30 /private/tmp/pms-demo-history-renewal-error.log
```

A stopped state between runs is normal; check the last exit code and logs. To force a check, run `launchctl kickstart gui/$(id -u)/com.pms.demo.history-renewal`. To disable automatic renewal, run `launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.pms.demo.history-renewal.plist` and remove that plist if it must remain disabled after login. The current consumer then continues only until its credentials expire. To reinstall, run `python3 scripts/install_history_renewal.py` from the repository root.

To explicitly renew now, run:

```sh
python3 scripts/renew_aws_history.py --force --profile personal \
  --bucket pms-demo-history-20261228105830889900000001 \
  --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer
```

The renewer reuses the already-built local image without downloading or rebuilding it. Build a new history image deliberately before deploying code changes. If Kafka retention no longer covers the checkpoint, the readiness check refuses to start the consumer. Do not delete the checkpoint or recreate the topic as a shortcut; investigate and reconcile the gap first.

## Scheduled PostgreSQL backups

The architect selected one backup per 24 hours and seven days of retention. The LaunchAgent `com.pms.demo.postgres-backup` checks every five minutes and writes a new backup only when the latest verified manifest is at least 24 hours old. It runs only while the Mac user is logged in and Docker and fresh role credentials are available; it retries on later checks if dependencies are unavailable. It shares a lock with credential renewal. It dumps the live PostgreSQL database, uploads the dump under `warehouse/backups/postgres/`, downloads it, verifies its SHA-256 and then writes a `.verified.json` manifest. The dump is held in memory during the operation, so this implementation is sized for the demo, not a large production database.

Terraform configures S3 lifecycle rules only for that prefix: current backup objects expire after seven days, noncurrent versions expire one day after they become noncurrent, and expired delete markers are cleaned. S3 processes lifecycle rules asynchronously, so physical removal and storage charges can continue beyond seven days. The Iceberg data and metadata prefixes are not targeted. The backup and warehouse share the same bucket and AWS account, so this is not protection against loss of that account or bucket.

```sh
launchctl print gui/$(id -u)/com.pms.demo.postgres-backup
tail -30 /private/tmp/pms-demo-postgres-backup.log
tail -30 /private/tmp/pms-demo-postgres-backup-error.log
python3 scripts/backup_pms_to_s3.py --force
```

A stopped state between checks is normal. Disable it with `launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.pms.demo.postgres-backup.plist`; delete that plist only if it must remain disabled after login. Reinstall with `python3 scripts/install_backup_agent.py`. To rehearse restoration of a verified backup, run `python3 tests/live_postgres_restore_e2e.py --backup-key warehouse/backups/postgres/<backup-name>.dump`; the test validates the sibling manifest and restores only into a new disposable PostgreSQL container. Do not restore over the live database without a separate, reviewed recovery procedure.

## Recovery evidence

- A live consumer was killed with SIGKILL. The LaunchAgent was triggered and recreated it with fresh credentials; it resumed from PostgreSQL offset 19045 and continued persisting batches to real S3.
  This rehearsal predates the on-demand guard added to the renewal agent; the current agent renews a running worker but does not relaunch a stopped one.
- `python3 tests/history_failure_recovery_e2e.py` uses disposable PostgreSQL and LocalStack S3 plus a unique topic on the running demo broker. It tested a process crash after an Iceberg merge and before the offset update, consumer network loss, PostgreSQL restart, S3 network interruption and refusal to skip a Kafka retention gap. It deletes its temporary resources; it does not stop the demo broker or access real AWS.
- `python3 tests/kafka_broker_restart_e2e.py` uses a separate disposable Kafka broker, PostgreSQL, S3 emulator and topic. It verifies a pending record survives a broker restart and that the consumer can resume. A joint service restart is a container rehearsal, not a host-loss test.
- `python3 tests/real_s3_catalog_restore_e2e.py` uses the scoped AWS role, a disposable topic, two disposable PostgreSQL instances and a unique S3 prefix. It backs up and restores the test catalog to a fresh database, reads the prior Iceberg decision from real S3, then writes a new decision. Its versioned test files remain under `s3://pms-demo-history-20261228105830889900000001/warehouse/recovery-tests/9a8f88d6c0b2/`; cleanup requires a separate, reviewed procedure that accounts for object versions.
- `python3 tests/live_postgres_restore_e2e.py --retain-backup` dumped the live demo PostgreSQL database, saved the dump under `s3://pms-demo-history-20261228105830889900000001/warehouse/backups/postgres/20261229T090613Z-77b4b0fb2c.dump`, downloaded it and verified its SHA-256, restored it into an isolated PostgreSQL instance, and read the restored Iceberg catalog from real S3. At the backup snapshot it contained 30 apartments and history offset 28045. This was a point-in-time backup; the later daily schedule and retention are described above. Restoring Kafka/Debezium state remains unverified.
- `python3 tests/localstack_dynamodb_restart_e2e.py` reproduced the demo LocalStack 3.4 configuration in isolation, inserted a current-price item and read the same item after a container restart. This one-item, low-load test does not prove a host-loss recovery or that LocalStack S3 persistence works.
- A disposable LaunchAgent ran the same scheduled backup script with `--force`; the verified copy `warehouse/backups/postgres/20261229T092537Z-c3105349ca.dump` was then restored to an isolated PostgreSQL instance and its Iceberg data read from real S3.
- A graph-preserving price-engine version was restored from a real Flink savepoint in an isolated cluster. The live price engine then resumed from a new stop-with-savepoint; the market job recovered from its checkpoint after the worker was replaced.
- `PMS_RECOVERY_FULL=1 python3 tests/cdc_fresh_restore_e2e.py` restored the latest verified PostgreSQL dump from real S3 into a disposable database, recreated Kafka and Debezium, checked the initial CDC snapshot, and observed a new reservation and cancellation. It then read existing Iceberg history through the restored PostgreSQL catalog, rebuilt current prices for all 30 apartments, verified the English calendar, and wrote a new decision ID to an isolated LocalStack S3 test bucket. Temporary databases, brokers, topics, DynamoDB table and test bucket were cleaned up.
- After the demo containers had stopped, the cold restart exposed that a newly submitted Flink job could resume Kafka offsets without restoring the job's keyed cost state. The live price job was restored from its saved state, then rebuilt with the verified configuration-first sequence: new empty payment replay topic, configuration checkpoint, 120-record payment snapshot, and a continuous mirror starting at offset 120. `python3 tests/pricing_today.py` and `node tests/ui_today.cjs` then passed for all 30 apartments.

These rehearsals do not establish full Mac/EC2 host recovery, broker-volume loss, off-host Kafka/LocalStack/Flink state, consistent platform-wide restore, cross-sink atomicity, production capacity, or automatic price correctness. PostgreSQL has a verified daily backup, but Kafka and Flink state are still local. A controlled Flink restart must use a savepoint; `scripts/submit_flink_jobs.sh` accepts `FLINK_JOB_RESTORE_SAVEPOINT` and `MARKET_PULSE_JOB_RESTORE_SAVEPOINT`, and the submit container now mounts the checkpoint volume. The recovery path is manual and needs the savepoint paths recorded before restarting the cluster. Retention is 24 hours or 2 GiB, whichever is reached first; at high throughput the size limit can expire first. Check backlog, disk, oldest offset and consumer progress before treating history as complete.

### Payment replay and live mirror

The active price job input is `price-engine-payment-replay-live.v4`; Debezium publishes canonical events to `payment-events.v1`, then `payment-replay-mirror` tails that topic with group `pms-payment-replay-mirror-v4`. The v3 topic remains as prior recovery evidence. The previous `price-engine-payment-replay.v1` topic is retained for incident evidence, but its payment records have expired. Both the canonical and prior replay topic once reported earliest offset 120 and log-end offset 120, which meant the old snapshot was no longer readable.

For a controlled rebuild, stop the old price job with a savepoint, start it with a fresh consumer group and an empty replay topic, and wait for a completed checkpoint with all configuration-topic offsets at their log ends. Then emit the persisted current payment lines through PostgreSQL CDC and start the mirror at the canonical topic's current end offset. This ordering is required because the engine drops payment events when the matching configuration has not arrived yet. The previous recovered runs used v2 and v3. The 2027-01-01 controlled rebuild used fresh `pms-price-rebuild-live-v4` and `price-engine-payment-replay-live.v4`; it copied source offsets [120,180), then the mirror started at source offset 180.

The mirror is at-least-once. It commits the canonical source offset only after publishing to the replay topic; duplicates are safe for the cost stage because payment lines are upserted by `event_id`. Its Kafka client must pass the record's `leader_epoch` to `OffsetAndMetadata`; omitting it causes a restart loop with `TypeError`. Check mirror logs and restart count as well as container state. Replay topics are retained for 24 hours or 2 GiB, whichever is reached first, and are not an off-host backup.

The market simulator now ticks every eight seconds. Because it rotates one night per tick, each night gets a new market signal about every 248 seconds, below the API's five-minute freshness limit. The latest check after that change found the history topic at offset 150975 and Iceberg committed through 117858, a backlog of 33117 records. A short earlier sample showed a decrease, but the measured rate varied; it is not enough to project a reliable drain time. Recheck both offsets over a longer interval before treating history as caught up. This is a point-in-time measurement, not a steady-state capacity guarantee.

After the live price and market jobs passed recovery, non-disruptive savepoints were recorded:

- Price engine: `file:/checkpoints/savepoints/savepoint-6d9947-4e9efd7adcde`
- Market windows: `file:/checkpoints/savepoints/savepoint-7b2891-64d73b9653a9`

For a controlled restart while those local files and Kafka data still exist, pass both paths to the Compose start. The submit container mounts the shared checkpoint volume and the submission script restores only when a path is supplied:

```sh
FLINK_JOB_RESTORE_SAVEPOINT=file:/checkpoints/savepoints/savepoint-6d9947-4e9efd7adcde \
MARKET_PULSE_JOB_RESTORE_SAVEPOINT=file:/checkpoints/savepoints/savepoint-7b2891-64d73b9653a9 \
PMS_PAYMENT_REPLAY_START_OFFSET=120 \
docker compose -f compose.yml -f compose.cdc.yml -f compose.engine.yml \
  -f compose.price-history.yml --profile cdc --profile engine \
  --profile payment-replay up -d
```

Those paths are point-in-time recovery markers, not rolling backups. Before a later planned restart, take new savepoints and replace the paths in the command. Do not use this command after permanent loss of the Mac or the Kafka/checkpoint volumes; the referenced files and event log would be gone.

## Temporary IAM setup permissions

The IAM user `moradabaz` was given the `pms-terraform-history-setup` policy so Terraform could create and configure the role. Its `iam:PutRolePolicy` permission can change the role's permissions, so an account administrator should remove the temporary IAM write actions after setup while retaining the permissions required to assume the role. The role trust directly names the same-account user; permissions boundaries or explicit denies can still affect assumption. Verify a new session and both agents after any policy change. Future Terraform changes to the role will require an appropriately authorized identity.
