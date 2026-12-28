# Current demo deployment

This diagram records the integration experiment, not a production architecture. As of the last local check, ten service containers were running. One-shot setup containers are excluded. The real S3 bucket exists but has no active history writer.

```mermaid
flowchart LR
    browser[Browser / property manager]
    api[API and UI container]
    simulator[Reservation simulator container]
    postgres[(PostgreSQL container)]
    debezium[Kafka Connect and Debezium container]
    kafka[(Kafka container)]
    zoo[ZooKeeper container]
    market[Synthetic market publisher container]
    jm[Flink JobManager container]
    tm[Flink TaskManager container]
    checkpoint[(Local checkpoint volume)]
    localstack[LocalStack container]
    dynamo[(Emulated DynamoDB)]
    consumer[History consumer: stopped]
    s3[(Real S3: provisioned, not connected)]

    browser -->|Calendar, apartments, reservations, rules| api
    api <-->|Portfolio, stays, costs, rules| postgres
    simulator -->|Synthetic stays and cancellations| postgres
    postgres -->|Changes to PMS records| debezium
    debezium -->|CDC events| kafka
    zoo <--> |Broker coordination| kafka
    market -->|Synthetic market observations| kafka
    kafka -->|PMS and market events| tm
    jm -->|Schedules pricing and five-minute metrics jobs| tm
    jm <--> checkpoint
    tm <--> checkpoint
    tm -->|Price decisions and five-minute windows| dynamo
    dynamo --- localstack
    api -->|Current prices and market windows| dynamo
    dynamo -.->|Streams: currently broken| consumer
    consumer -.->|Not connected| s3
```

The market publisher reuses the upstream generator but bypasses Kinesis because the local Kinesis subprocess exhausted memory. This does not validate the original Kinesis path. `RUNNING` Flink jobs and the API's configured feed status do not prove that prices are current or that all data are present. The API withholds decisions older than five minutes or known to use a mismatched strategy or manual override; this is only a partial safeguard. See [the local runbook](../runbooks/local.md) for recovery findings and constraints.
