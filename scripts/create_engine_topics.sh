#!/bin/sh
set -eu
for topic in payment-events.v1 apartment-market-segments.v1 pricing-strategies.v1 owner-contracts.v1 manual-overrides.v1 booking-events.v1 cost-definitions.v1 cost-allocation-rules.v1 company-cost-occurrences.v1 market-price-bridge.v1; do
  kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
