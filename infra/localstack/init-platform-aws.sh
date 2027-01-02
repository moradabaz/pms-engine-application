#!/bin/bash
# Platform-owned LocalStack bootstrap for the normal Kafka-based demo path.
# Kinesis is intentionally excluded; see compose.kinesis.yml for its opt-in path.
set -euo pipefail

REGION="eu-west-1"

create_bucket() {
  local bucket="$1"
  echo ">> [Platform LocalStack] Ensuring S3 bucket: ${bucket}"
  awslocal s3api head-bucket --bucket "$bucket" --region "$REGION" >/dev/null 2>&1 || \
    awslocal s3 mb "s3://${bucket}" --region "$REGION"
}

create_table() {
  local table="$1"
  local attributes="$2"
  local key_schema="$3"
  local stream_specification="${4:-}"
  echo ">> [Platform LocalStack] Ensuring DynamoDB table: ${table}"
  awslocal dynamodb describe-table --table-name "$table" --region "$REGION" >/dev/null 2>&1 && return 0
  if [[ -n "$stream_specification" ]]; then
    awslocal dynamodb create-table --table-name "$table" \
      --attribute-definitions $attributes --key-schema $key_schema \
      --billing-mode PAY_PER_REQUEST --stream-specification "$stream_specification" \
      --region "$REGION"
  else
    awslocal dynamodb create-table --table-name "$table" \
      --attribute-definitions $attributes --key-schema $key_schema \
      --billing-mode PAY_PER_REQUEST --region "$REGION"
  fi
}

create_bucket pms-iceberg
create_bucket pms-lakehouse

create_table price_decision \
  'AttributeName=apartment_id,AttributeType=S AttributeName=target_date,AttributeType=S' \
  'AttributeName=apartment_id,KeyType=HASH AttributeName=target_date,KeyType=RANGE' \
  'StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES'
create_table stream_checkpoints \
  'AttributeName=shard_id,AttributeType=S' \
  'AttributeName=shard_id,KeyType=HASH'
create_table market_pulse_5min \
  'AttributeName=segment_key,AttributeType=S AttributeName=window_start,AttributeType=S' \
  'AttributeName=segment_key,KeyType=HASH AttributeName=window_start,KeyType=RANGE'
create_table bookings_created_5min \
  'AttributeName=apartment_id,AttributeType=S AttributeName=window_start,AttributeType=S' \
  'AttributeName=apartment_id,KeyType=HASH AttributeName=window_start,KeyType=RANGE'
create_table bookings_cancelled_5min \
  'AttributeName=apartment_id,AttributeType=S AttributeName=window_start,AttributeType=S' \
  'AttributeName=apartment_id,KeyType=HASH AttributeName=window_start,KeyType=RANGE'

echo ">> [Platform LocalStack] Bootstrap complete."
