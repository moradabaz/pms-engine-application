# Kafka price-history Bronze runbook

## Purpose

The `lakehouse-consumer` service in `compose.history.aws.yml` runs the Kafka-to-S3 Bronze writer. It stores immutable gzip JSONL objects under the approved bucket's `warehouse/bronze/price-decisions/` prefix. It does not write Iceberg. A later pipeline will build Iceberg/Silver data from these objects.

The writer preserves each Kafka value and adds `_loaded_at`, `resource_name`, topic, partition, offset, and Kafka timestamp fields. `resource_name` is the source topic. S3 prefixes use a UTC date and do not include an hour directory.

## Start or renew the writer

Start the worker with a scoped role session. The launcher checks Kafka and PostgreSQL before it recreates only the history container. `--allow-retained-start` is appropriate only for a new Bronze consumer after the source range has been reviewed; it does not reconstruct events Kafka has already deleted.

```sh
PMS_ICEBERG_CATALOG_URL='postgresql+psycopg://pms:local-demo-only@postgres:5432/pms?options=-csearch_path%3Diceberg_catalog' \
python3 scripts/start_aws_history.py --profile personal \
  --bucket pms-demo-history-20261228105830889900000001 \
  --role-arn arn:aws:iam::940596268510:role/pms-demo-history-writer \
  --skip-build --consumer-name pms-price-history-bronze-v1 \
  --batch-size 1500 --allow-retained-start
```

The default batch size is 1,500; permitted values are 1–5,000. The default flush interval is five seconds. `PMS_HISTORY_BRONZE_PREFIX` can override `warehouse/bronze/price-decisions` but must remain inside a prefix permitted by the scoped S3 role.

Credential renewal reads the active consumer name and batch size from the running container and uses them when it recreates the worker. Do not put temporary credentials in this runbook or in source control.

## Verify the writer

Check that the container is running and inspect its recent batch summaries:

```sh
docker compose ps lakehouse-consumer
docker logs --since 10m pms-engine-application-lakehouse-consumer-1 \
  | grep 'Bronze batch persisted'
```

Compare the topic end with the PostgreSQL Bronze checkpoint:

```sh
docker exec pms-engine-application-kafka-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka:29092 \
  --topic price-decision-events.v1 --time -1
docker exec pms-engine-application-postgres-1 psql -U pms -d pms -Atc \
  "select consumer_name||'|'||topic||'|'||partition_id||'|'||next_offset||'|'||updated_at
   from iceberg_catalog.price_history_offsets
   where consumer_name='pms-price-history-bronze-v1'
     and topic='price-decision-events.v1' and partition_id=0;"
```

List Bronze objects without exposing credentials:

```sh
aws s3 ls s3://pms-demo-history-20261228105830889900000001/warehouse/bronze/price-decisions/ --recursive
```

Object keys contain `ingest_date`, `resource_name`, partition, and offset bounds. Each decompressed line has `_loaded_at` and `resource_name` audit fields plus the original Kafka payload and source metadata.

## Failure and replay behavior

The consumer writes all S3 objects for a batch before advancing the PostgreSQL next offset. If an S3 upload fails, the checkpoint stays unchanged. If the process stops after an object upload but before checkpointing, it replays the batch; deterministic offset-range keys overwrite the same objects when the replay has identical boundaries. Downstream jobs must deduplicate by Kafka topic, partition, and offset because a changed batch boundary can create overlapping object ranges.

If the worker reports that the checkpoint is older than Kafka's earliest retained offset, stop and investigate. Do not reset the offset or purge the topic as a recovery shortcut. Check the UI projection's separate consumer-group offset as well; the Bronze checkpoint does not represent UI progress.

Kafka retention remains 24 hours or 2 GiB per partition. S3 Bronze is the durable archive for this path, but Kafka still provides a replay window. Manual deletion is unnecessary while the configured retention has headroom and must not cross any required consumer's offset.

## Current limitation

This worker implements Bronze landing only. It does not create an Iceberg table or run a compaction/curation job. The previous Iceberg history table remains in S3; new records written by the Bronze consumer require the planned downstream pipeline before they appear in Iceberg analytics.
