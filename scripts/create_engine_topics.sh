#!/bin/sh
set -eu
for topic in payment-events.v1 price-engine-payment-replay.v1 price-engine-payment-replay-live.v3 price-engine-payment-replay-live.v4 apartment-market-segments.v1 pricing-strategies.v1 owner-contracts.v1 manual-overrides.v1 booking-events.v1 cost-definitions.v1 cost-allocation-rules.v1 company-cost-occurrences.v1 market-price-bridge.v1; do
  kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
# Keep the replay copy available while the price job is recovering.
for topic in price-engine-payment-replay.v1 price-engine-payment-replay-live.v3 price-engine-payment-replay-live.v4; do
  kafka-configs --bootstrap-server kafka:29092 --alter --entity-type topics --entity-name "$topic" --add-config retention.ms=86400000,retention.bytes=2147483648
done
# First-cut log is bounded by both time and size, whichever is reached first.
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic price-decision-events.v1 --partitions 1 --replication-factor 1 --config retention.ms=86400000 --config retention.bytes=2147483648 --config segment.bytes=67108864
