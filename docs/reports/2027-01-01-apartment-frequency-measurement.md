# Demo apartment activity profile — measurement log

**Date:** 2027-01-01 UTC  
**Status:** Reduced profile implemented and running. `market-pulse-job` remains paused with a savepoint because the full two-job stack exceeded the 80% TaskManager memory guardrail before the test.

## 1. Preflight and workload shape

Before generating load, the stack was checked with:

```sh
docker ps --format '{{.Names}}\t{{.Status}}\t{{.Ports}}'
docker stats --no-stream --format '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}'
```

Relevant starting samples:

```text
pms-engine-application-flink-taskmanager-1  107.05%  2.58GiB / 3GiB  86.00%
pms-engine-application-lakehouse-consumer-1 0.06%    60.15MiB / 768MiB 7.83%
```

No market simulator was running. The output topic and Bronze checkpoint were aligned before the run:

```text
price-decision-events.v1:0:200323
pms-price-history-bronze-v1|200323
```

PostgreSQL showed 30 apartments: 15 in Barcelona and 15 in Madrid. There are no Valencia apartments in this seed. Each city has eight apartments in one one-bedroom market segment and seven in the other.

The two high-cadence representative pairs are:

| City | Representative apartments | Market segment used by the engine |
| --- | --- | --- |
| Barcelona | APT-001, APT-002 | Eixample / apartment / 1 bedroom |
| Madrid | APT-016, APT-017 | Centro / apartment / 1 bedroom |

The market event contract is keyed by market segment rather than apartment. Therefore the selected segments also refresh the other apartments in Eixample and Centro. This profile gives 16 apartments normal segment updates and 14 apartments slower updates; it cannot isolate just four apartments without changing the engine event contract.

## 2. Create headroom before the run

The full stack was over the 80% guardrail, so `market-pulse-job` was stopped with a canonical savepoint. The price job stayed active:

```sh
docker exec pms-engine-application-flink-jobmanager-1 \
  /opt/flink/bin/flink stop -d \
  -p file:///checkpoints/benchmark-frequency-20270102 \
  5cb05d7fe6059964581e2a849b53da7f -m flink-jobmanager:8081
```

Result:

```text
Savepoint completed. Path: file:/checkpoints/benchmark-frequency-20270102/savepoint-5cb05d-29ef0ef8fc61
```

After the pause, TaskManager memory fell to 2.306 GiB / 3 GiB (76.87%). CPU remained around 105% of one core. The market-pulse job was not restored during this experiment because the earlier two-job sample was 85–86% memory.

## 3. Profile applied

The demo market simulator now sends two selected segment keys every eight-second tick. The other 16 segment keys are sent every fifth tick. Tick zero sends all segments once to seed broad price coverage. The Compose default is `MARKET_SIMULATOR_SLOW_EVERY_TICKS=5`; setting it to `1` runs every segment on every tick for a comparison control.

The producer log confirms the schedule:

```text
tick=0; normal_segments=2; slow_segments=16; slow_every_ticks=5
tick=1; normal_segments=2; slow_segments=0; slow_every_ticks=5
tick=5; normal_segments=2; slow_segments=16; slow_every_ticks=5
tick=6; normal_segments=2; slow_segments=0; slow_every_ticks=5
```

## 4. Verification

The market-date tests and the new cadence tests were run in the engine container:

```sh
docker run --rm \
  -e PYTHONPATH=/app/libs/shared-schemas/src:/app/services/market-ingestor/src \
  -v /Users/morad/Projects/pms-engine-application/scripts/demo_market_to_kafka.py:/scripts/demo_market_to_kafka.py:ro \
  -v /Users/morad/Projects/pms-engine-application/tests/test_demo_market_today.py:/test_demo_market_today.py:ro \
  infra-kinesis-kafka-bridge:latest \
  /app/.venv/bin/python /test_demo_market_today.py
```

```text
....
Ran 4 tests in 0.008s
OK
```

`git diff --check -- scripts/demo_market_to_kafka.py tests/test_demo_market_today.py compose.engine.yml` returned no output.

## 5. A/B measurement

The runs used the same eight-second tick, the same running price job, and the same one-partition Kafka topics. The reduced window was measured first; the full-frequency control followed. Kafka offsets count records, so the rate is `(end offset - start offset) / elapsed seconds * 60`.

| Profile | Window | Market input offsets | Market records/min | Price decision offsets | Decisions/min | TaskManager memory |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Reduced: 2 segments each tick, other 16 every 5th tick | 120 s | 456904 → 457208 (+304) | 152 | 210011 → 211075 (+1064) | 532 | 77.62% → 78.54% |
| Control: all 18 segments each tick | 75 s | 457208 → 457928 (+720) | 576 | 211075 → 212217 (+1142) | 914 | 78.42% → 78.46% |

CPU samples were noisy and did not show a meaningful reduction: approximately 105% during the reduced window and 107–116% during the full-frequency control. These Docker percentages are roughly one busy CPU core, not a percent of the whole host.

In these short windows, the reduced profile emitted **73.6% fewer market records/minute** and **41.8% fewer price decisions/minute** than the full-frequency control. TaskManager memory remained below 80% in both runs, but it stayed close to the threshold. This does not establish a safe full-stack capacity: `market-pulse-job` was paused throughout.

## 6. Bronze/S3 drain and clock error

After the control window, the engine continued emitting decisions from in-flight market records. Bronze wrote 120-record JSONL batches and caught up. The final control offsets were:

```text
price-decision-events.v1:0:212755
pms-price-history-bronze-v1|212755
```

The last observed write was `records=120`, `objects=1`, `compressed_bytes=29439`, `next_offset=212755`, `write_ms=314`. An S3 list confirmed 149 objects under the Bronze prefix, not truncated. The latest listed key ended at offset 212755:

```text
warehouse/bronze/price-decisions/ingest_date=2027-01-01/resource_name=price-decision-events.v1/kafka_partition=0/offset_start=212635_offset_end_exclusive=212755.jsonl.gz
size=29439; last_modified=2027-01-01T17:42:38+00:00
```

During the earlier part of the run the consumer exited with `exit=1`, `OOMKilled=false`, after a PutObject error:

```text
botocore.exceptions.ClientError: An error occurred (RequestTimeTooSkewed)
when calling the PutObject operation: The difference between the request time and the current time is too large.
```

Its checkpoint was 202699 while Kafka later reached 208699. No records were purged. At 17:34:48Z, `date -u` and the public S3 `Date` response header both showed `2027-01-01T17:34:48Z`. The existing consumer was restarted from 202699 and persisted four 1,500-record batches. Kafka and Bronze then matched at 208699. The immediate failure is established; its original clock or request-path cause is not.

## 7. Final state

The reduced profile was activated again. The API health check returned `{"status":"ok","pricing_engine":"configured"}`. At 17:50:49Z, the reduced simulator and Bronze consumer were running; TaskManager was at 78.33% memory and 106.20% CPU. Kafka was at 216011 and Bronze at 215947, a 64-offset in-flight batch. S3 listed 191 objects, not truncated; the newest object ended at 215947 and was 16409 bytes. Earlier, at 17:46:50Z, Kafka and Bronze matched at 213691. No records were purged.

## Conclusion

The reduced market cadence materially lowered event and decision rates in the measured A/B windows. It did **not** materially lower observed CPU or memory in these short runs; the Flink worker load is already high with the price job alone. Bronze caught up after the clock-related interruption and the final reduced run.

The result supports the reduced cadence as a demo traffic policy. It does not show that the full stack is stable under sustained load, and it does not implement a strict four-apartment cadence: the market contract operates at segment granularity. See [ADR 0003](../adr/0003-kafka-history-backpressure-and-scaling.md) for the architecture decision context.
