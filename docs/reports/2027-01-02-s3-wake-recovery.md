# S3 writer recovery after host sleep

Implementation and verification log. Failures are injected in an isolated test; host sleep and AWS clock changes are not induced.


### 2027-01-02T01:02:24.712017+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p test_history_recovery.py
```

```text
.S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
..S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=2/6 retry_seconds=2; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=3/6 retry_seconds=4; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=4/6 retry_seconds=8; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=5/6 retry_seconds=16; same object retained; clock skew requires synchronized system time
.History session interrupted; error_type=ClientError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
History session interrupted; error_type=OperationalError retry_seconds=10; reopen from durable checkpoint; expired credentials require host renewal
.
----------------------------------------------------------------------
Ran 5 tests in 0.002s

OK

exit_code=0
```

### 2027-01-02T01:03:08.575644+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p 'test_bronze*.py'
```

```text
..EE
======================================================================
ERROR: test_lost_checkpoint_connection_reopens_and_replays_before_committing (test_bronze_recovery_session.SessionRecoveryTests.test_lost_checkpoint_connection_reopens_and_replays_before_committing)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/workspace/tests/test_bronze_recovery_session.py", line 67, in test_lost_checkpoint_connection_reopens_and_replays_before_committing
    supervise(lambda: bronze.run_session(SimpleNamespace(check=False)), sleep)
  File "/workspace/infra/history/history_recovery.py", line 77, in supervise
    return session()
           ^^^^^^^^^
  File "/workspace/tests/test_bronze_recovery_session.py", line 67, in <lambda>
    supervise(lambda: bronze.run_session(SimpleNamespace(check=False)), sleep)
                      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/workspace/infra/history/bronze_consumer.py", line 117, in run_session
    if not cur.fetchone()[0]:
           ~~~~~~~~~~~~~~^^^
TypeError: 'Mock' object is not subscriptable

======================================================================
ERROR: test_s3_failure_never_commits_checkpoint_and_closes_resources (test_bronze_recovery_session.SessionRecoveryTests.test_s3_failure_never_commits_checkpoint_and_closes_resources)
----------------------------------------------------------------------
Traceback (most recent call last):
  File "/workspace/tests/test_bronze_recovery_session.py", line 45, in test_s3_failure_never_commits_checkpoint_and_closes_resources
    bronze.run_session(SimpleNamespace(check=False))
  File "/workspace/infra/history/bronze_consumer.py", line 117, in run_session
    if not cur.fetchone()[0]:
           ~~~~~~~~~~~~~~^^^
TypeError: 'Mock' object is not subscriptable

----------------------------------------------------------------------
Ran 4 tests in 0.003s

FAILED (errors=2)

exit_code=1
```

### 2027-01-02T01:03:20.607879+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p 'test_bronze*.py'
```

```text
..History session interrupted; error_type=OperationalError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
..
----------------------------------------------------------------------
Ran 4 tests in 0.003s

OK

exit_code=0
```

### 2027-01-02T01:03:20.984068+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p test_renew_history.py
```

```text
..
----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK

exit_code=0
```

### 2027-01-02T01:03:21.280890+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p test_kafka_history_offsets.py
```

```text
E
======================================================================
ERROR: test_kafka_history_offsets (unittest.loader._FailedTest.test_kafka_history_offsets)
----------------------------------------------------------------------
ImportError: Failed to import test module: test_kafka_history_offsets
Traceback (most recent call last):
  File "/usr/local/lib/python3.11/unittest/loader.py", line 419, in _find_test_path
    module = self._get_module_from_name(name)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/lib/python3.11/unittest/loader.py", line 362, in _get_module_from_name
    __import__(name)
  File "/workspace/tests/test_kafka_history_offsets.py", line 3, in <module>
    from kafka_consumer import validate_offset
ModuleNotFoundError: No module named 'kafka_consumer'


----------------------------------------------------------------------
Ran 1 test in 0.000s

FAILED (errors=1)

exit_code=1
```

### 2027-01-02T01:03:31.730151+00:00

```sh
docker run --rm --network none --memory 256m -e PYTHONPATH=/workspace/infra/history -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p test_kafka_history_offsets.py
```

```text
..
----------------------------------------------------------------------
Ran 2 tests in 0.000s

OK

exit_code=0
```

### 2027-01-02T01:03:31.791628+00:00

```sh
git diff --check
```

```text

exit_code=0
```

### 2027-01-02T01:03:32.860279+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 104.97% 2.224GiB / 3GiB 74.12%
pms-engine-application-lakehouse-consumer-1 0.11% 60.09MiB / 768MiB 7.82%

exit_code=0
```

### 2027-01-02T01:03:33.908545+00:00

```sh
docker exec pms-engine-application-flink-jobmanager-1 flink list -r
```

```text
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
WARNING: Unknown module: jdk.compiler specified to --add-exports
Waiting for response...
------------------ Running/Restarting Jobs -------------------
01.01.2027 17:58:19 : 914bfe2d5e17ddafc6233a2009edf3a9 : pms-price-engine (RUNNING)
01.01.2027 17:58:23 : dae20c2bb557b6971b9d153b321e344a : market-pulse-job (RUNNING)
--------------------------------------------------------------

exit_code=0
```

### 2027-01-02T01:04:11.516807+00:00

```sh
python3 scripts/start_aws_history.py --profile personal --bucket pms-demo-history-20261228105830889900000001 --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer --skip-build --consumer-name pms-price-history-bronze-v1 --batch-size 1500
```

```text
time="2027-01-02T02:03:59+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04, pms-engine-application-payment-replay-mirror-1) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-run-1ed9aef26b8e Creating 
 Container pms-engine-application-lakehouse-consumer-run-1ed9aef26b8e Created 
2027-01-02 01:03:59,850 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-02 01:03:59,851 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.4', 29092)]>: Broker version identified as 2.6
2027-01-02 01:03:59,851 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-02 01:03:59,852 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-02 01:03:59,852 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-02 01:03:59,852 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 
2027-01-02 01:03:59,954 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 
Kafka Bronze readiness OK: topic=price-decision-events.v1 partition=0 next_offset=238443
Starting history consumer with temporary credentials expiring at 2027-01-02T02:04:00+00:00
time="2027-01-02T02:04:01+01:00" level=warning msg="Found orphan containers (pms-memory-soak-market, pms-memory-test-market, pms-engine-application-market-kafka-simulator-run-8ddde9e15d51, pms-engine-application-market-kafka-simulator-run-490f8b2244db, pms-engine-application-market-kafka-simulator-run-3eb6c2c59d38, pms-engine-application-payment-replay-mirror-run-e82bb313ba04, pms-engine-application-payment-replay-mirror-1) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container pms-engine-application-lakehouse-consumer-1 Recreate 
 Container pms-engine-application-lakehouse-consumer-1 Recreated 
 Container pms-engine-application-lakehouse-consumer-1 Starting 
 Container pms-engine-application-lakehouse-consumer-1 Started 

exit_code=0
```

### 2027-01-02T01:04:44.651703+00:00

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

```text
INFO:botocore.credentials:Found credentials in environment variables.
WARNING:pms.history.recovery:S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
WARNING:pms.history.recovery:S3 PUT interrupted; code=ReadTimeoutError attempt=2/6 retry_seconds=2; same object retained; clock skew requires synchronized system time
Traceback (most recent call last):
  File "<stdin>", line 34, in <module>
TypeError: 'S3' object does not support the context manager protocol

exit_code=1
```

### 2027-01-02T01:05:00.269776+00:00

```sh
docker exec -i pms-engine-application-lakehouse-consumer-1 /app/.venv/bin/python -
```

```text
INFO:botocore.credentials:Found credentials in environment variables.
WARNING:pms.history.recovery:S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
WARNING:pms.history.recovery:S3 PUT interrupted; code=ReadTimeoutError attempt=2/6 retry_seconds=2; same object retained; clock skew requires synchronized system time
{"status": "PASS", "attempts": 3, "same_key_and_bytes": true, "s3_readback_matches": true, "diagnostic_object": "warehouse/recovery-probes/dcaaee68-2e4e-450c-a3b7-d027713c9836.jsonl.gz", "note": "synthetic errors; object retained outside Bronze price dataset"}

exit_code=0
```

### 2027-01-02T01:05:05.498938+00:00

```sh
docker restart --timeout 5 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-lakehouse-consumer-1

exit_code=0
```

### 2027-01-02T01:05:26.586808+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p 'test_bronze*.py'
```

```text
..History session interrupted; error_type=OperationalError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
...
----------------------------------------------------------------------
Ran 5 tests in 0.004s

OK

exit_code=0
```

### 2027-01-02T01:05:27.352638+00:00

```sh
docker run --rm --network none --memory 256m -v /Users/morad/Projects/pms-engine-application:/workspace:ro -w /workspace pms-platform-history:0.1 /app/.venv/bin/python -m unittest discover -s tests -p test_history_recovery.py
```

```text
.S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
..S3 PUT interrupted; code=RequestTimeTooSkewed attempt=1/6 retry_seconds=1; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=2/6 retry_seconds=2; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=3/6 retry_seconds=4; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=4/6 retry_seconds=8; same object retained; clock skew requires synchronized system time
S3 PUT interrupted; code=RequestTimeTooSkewed attempt=5/6 retry_seconds=16; same object retained; clock skew requires synchronized system time
.History session interrupted; error_type=ClientError retry_seconds=5; reopen from durable checkpoint; expired credentials require host renewal
History session interrupted; error_type=OperationalError retry_seconds=10; reopen from durable checkpoint; expired credentials require host renewal
.
----------------------------------------------------------------------
Ran 5 tests in 0.002s

OK

exit_code=0
```

### 2027-01-02T01:05:29.420077+00:00

```sh
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}} {{.MemPerc}}' pms-engine-application-flink-taskmanager-1 pms-engine-application-lakehouse-consumer-1
```

```text
pms-engine-application-flink-taskmanager-1 105.95% 2.228GiB / 3GiB 74.28%
pms-engine-application-lakehouse-consumer-1 0.07% 52.32MiB / 768MiB 6.81%

exit_code=0
```

### 2027-01-02T01:05:29.468533+00:00

```sh
docker logs --tail 10 pms-engine-application-lakehouse-consumer-1
```

```text
2027-01-02 01:04:12,090 INFO Found credentials in environment variables.
2027-01-02 01:04:12,126 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=238443 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions
2027-01-02 01:05:05,678 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-02 01:05:05,680 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <checking_api_versions_recv> [IPv4 ('172.19.0.4', 29092)]>: Broker version identified as 2.6
2027-01-02 01:05:05,680 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-02 01:05:05,682 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connecting> [IPv4 ('172.19.0.4', 29092)]>: connecting to kafka:29092 [('172.19.0.4', 29092) IPv4]
2027-01-02 01:05:05,683 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=1 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Connection complete.
2027-01-02 01:05:05,683 INFO <BrokerConnection client_id=kafka-python-2.2.3, node_id=bootstrap-0 host=kafka:29092 <connected> [IPv4 ('172.19.0.4', 29092)]>: Closing connection. 
2027-01-02 01:05:05,789 INFO Found credentials in environment variables.
2027-01-02 01:05:05,817 INFO Bronze consumer ready; topic=price-decision-events.v1 partition=0 next_offset=238443 batch_size=1500 bucket=pms-demo-history-20261228105830889900000001 prefix=warehouse/bronze/price-decisions

exit_code=0
```

### 2027-01-02T01:05:30.255074+00:00

```sh
docker exec pms-engine-application-kafka-1 kafka-get-offsets --bootstrap-server kafka:29092 --time -1 --topic price-decision-events.v1
```

```text
price-decision-events.v1:0:238443

exit_code=0
```

### 2027-01-02T01:05:30.350283+00:00

```sh
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -At -c 'select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets where consumer_name='"'"'pms-price-history-bronze-v1'"'"''
```

```text
pms-price-history-bronze-v1|238443|2027-01-01 19:27:34.980442+00

exit_code=0
```

## Implemented behavior

- `infra/history/history_recovery.py`: classifies retryable SDK/network, Kafka and PostgreSQL errors. S3 retries the exact same key and bytes using a new SDK client and fresh signing operation; six application attempts, waits 1/2/4/8/16 seconds. SDK connect/read timeouts are 5/15 seconds with two attempts per call. This is bounded per PUT round, not an absolute wall-clock timeout if the machine sleeps.
- `bronze_consumer.py`: separates one resource-owning session from its supervisor. After exhausted transient retries, Kafka interruption, credential expiry or lost PostgreSQL connection, close resources, cool down (5/10/20/40, max 60 seconds), reconnect, reacquire the writer lock and read/validate the durable checkpoint again. Metadata unavailability is recoverable; an incompatible partition count remains fatal. Validation errors, AccessDenied, signature mismatch, retention gaps and competing-writer ownership are not silently bypassed.
- S3 success remains a prerequisite for saving progress. A checkpoint-connection failure after a successful upload causes replay, not record loss. Changed batch boundaries may still produce overlapping ranges: downstream deduplication by topic/partition/offset remains necessary. This does not claim exactly-once S3/PG atomicity.
- The active Compose overlay mounts the recovery module; the Dockerfile also includes it for future image builds. Only the history container was recreated/restarted; neither Flink job was resubmitted. No producer load was started.

## Verification results

Fourteen relevant unit tests passed: five error/retry cases, five Bronze format/session cases, two credential renewal cases and two offset-validation cases. Initial fixture/import problems and their corrections are preserved in the raw outputs above. The real S3 probe first injected RequestTimeTooSkewed, then an artificial ReadTimeoutError after a successful real PUT, then succeeded on its third application attempt. Reading the object back confirmed identical bytes. The first probe attempt exposed a context-manager misuse in the probe helper, which was corrected and rerun successfully; it was not a writer recovery failure. Diagnostic objects from the probe attempts remain under `warehouse/recovery-probes/` and are excluded from `warehouse/bronze/price-decisions/`.

The reproducible opt-in S3 probe is `tests/s3_wake_recovery_probe.py`; the command above feeds that script into the history container. It uses its scoped AWS environment without printing secrets. The mocked errors are injected only in the probe's own process. It does not change the live worker's clock, clients, Kafka topics or checkpoints.

After deployment the live writer reported ready at next_offset=238443, batch_size=1500. Kafka end and PostgreSQL next offset both remained 238443, as expected with no source generator. The isolated real-S3 probe verifies the new upload path; this run does not claim a new end-to-end price event was generated. TaskManager was at 74.28% (2.228 GiB / 3 GiB), below the 75% warning; the writer used about 52 MiB. Both Flink jobs stayed RUNNING in the preflight.

Credential-renewal service check:
```sh
launchctl list | rg -i 'pms.*history|history.*pms'
```
```text
-  0  com.pms.demo.history-renewal
```

The existing LaunchAgent is installed and its last exit was successful. Renewal still depends on the personal AWS profile and host scheduling. Full host sleep/resume and expired-credential renewal were simulated at unit boundaries rather than deliberately forcing another sleep. The recovery mechanism does not adjust the system clock; persistent skew can still prevent uploads until time synchronizes. It holds/replays the uncommitted range and logs cooldown retries while Kafka retention remains finite.

Operational instructions are in [the Bronze runbook](../runbooks/bronze-history.md#recovery-after-laptop-sleep). No code was changed in the reference `pms-price-engine` repository.

### 2027-01-02T01:06:10.830249+00:00

```sh
git diff --check
```

```text

exit_code=0
```
