# Bravo Manager RMS · first-cut UI checklist

Use this list to track the first-cut RMS UI and data work. Remove an item after it is implemented and verified; keep blocked data integrations listed with their dependency.

## Apartment price detail

- [x] Add a visual placeholder for price movement versus the previous recommendation.
- [x] Add a zone-average 15-minute metric slot and show an explicit unavailable state when no value is available.
- [x] Add an empty price-history chart area with an explicit unavailable state.
- [x] Verify and deploy the weighted 15-minute zone average end to end. New engine windows emit `sample_size_total`; API combines three contiguous windows and maps the segment to apartment detail. Verified live API values for Eixample and Gràcia on 2026-12-30.
- [x] Seed and verify price history end to end: validated 930 current DynamoDB decisions, published them to Kafka, wrote 930 distinct decisions to Iceberg/S3, and confirmed the consumer checkpoint reached Kafka end offset 157148. The API returns the seeded point for `APT-001` on 2027-01-28.
- [x] Add a Kafka-to-PostgreSQL projection for the apartment chart and compare the latest two same-apartment, same-night decisions. The chart and direction/amount render from this table; with only one seeded point, the UI correctly shows no change yet.
- [ ] Verify a newly calculated price flows through the patched Flink sink into both DynamoDB and S3. The Flink jobs are `RUNNING`, but the final price-decision sink has emitted zero records since restoration; the old DynamoDB values are stale.
- [ ] Archive five-minute market windows and the PMS booking/cost events for cold performance metrics. They remain hot in DynamoDB/PostgreSQL and are not part of the current S3 price-decision dataset.
- [ ] Connect S3/Iceberg history to long-range charts and future dbt/MetricFlow models. The current chart reads the recent PostgreSQL projection; Kafka retention is limited to 24 hours or 2 GiB.
