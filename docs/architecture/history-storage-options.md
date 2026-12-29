# Price history: source options after the LocalStack Streams failure

Status: architect decision required before changing the approved DynamoDB Streams → S3 path. The current S3 bucket is real; no DynamoDB table has been provisioned in AWS.

## Findings

LocalStack's backend for DynamoDB Streams has repeatedly exhausted its Node.js heap. The existing price table's stream ARN is now unreadable. A new, isolated emulator allowed a target-table probe and supported a short Streams → Iceberg integration test, but that does not prove sustained operation or historical completeness. DynamoDB Streams retention is limited; events missing during an outage cannot be reconstructed from current table values.

An illustrative local sample recorded 360 records entering the Flink decision-sink operator in 10 seconds, and a sample of 30 current decision items had a median compact JSON size around 6,043 bytes. These are brief samples, not a load test: operator input is not a count of successful AWS writes, and JSON size is not AWS's item-size billing calculation. The market simulator currently cycles 30 dates at five seconds per date. Actual write volume, item size, retries and idle time must be measured before setting a budget.

As a *hypothetical* cost sensitivity example only, if 36 successful writes/second run continuously for 730 hours and each is billed as six write request units (WRU), that is about 568 million WRU/month. At the reference on-demand Ireland rate of $0.705 per million WRU, that alone would be approximately $400/month. The actual bill could differ substantially and also includes reads, storage, requests to Streams, S3, networking, other workloads and taxes. AWS bills writes in 1 KiB increments. References: [AWS on-demand pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/), [regional price reference](https://dynobase.dev/dynamodb-pricing-calculator/), [AWS Streams pricing](https://aws.amazon.com/dynamodb/pricing/).

## Options

1. **Real DynamoDB and real S3.** Preserves the approved DynamoDB Streams → S3 flow and avoids reliance on LocalStack for the hot table. It incurs actual AWS charges and requires explicit throughput/cost limits, least-privilege roles, operational monitoring and a cost rehearsal. Streams still has finite retention and does not by itself solve recovery after a longer outage. The current data, update frequency and sink behavior must be measured and controlled before enabling this option.
2. **LocalStack DynamoDB, durable Kafka price decisions → S3.** Keep DynamoDB as the current-price read model, but publish each pricing decision to a retained Kafka topic and build history from that durable log. This changes the approved history source, requires changes and tests in the price engine, and does not make the single-host Kafka setup production-available. The retained log enables a controlled replay within its retention period.
3. **LocalStack DynamoDB Streams → real S3 as a demo only.** Recreate the emulated stream while preserving the previous volume, reduce load, and disclose that history may have gaps. This is closest to the approved topology but cannot honestly be accepted as reliable history or production-ready without fixing the emulator and testing longer runs and recovery.

The architect selected the Kafka log with LocalStack DynamoDB and real S3. Terraform has created a scoped writer role; the demo consumer is active. The Iceberg catalog and offsets use the platform PostgreSQL schema `iceberg_catalog`. An isolated catalog backup has been restored against real S3, while full host recovery and coordinated production backups remain open.
