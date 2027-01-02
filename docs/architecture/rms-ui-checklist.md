# Bravo Manager RMS · first-cut UI checklist

Use this list to track the first-cut RMS UI and data work. Remove an item after it is implemented and verified; keep blocked data integrations listed with their dependency.

## Apartment price detail

- [x] Add a visual placeholder for price movement versus the previous recommendation.
- [x] Add a zone-average 15-minute metric slot and show an explicit unavailable state when no value is available.
- [x] Add an empty price-history chart area with an explicit unavailable state.
- [x] Verify and deploy the weighted 15-minute zone average end to end. New engine windows emit `sample_size_total`; API combines three contiguous windows and maps the segment to apartment detail. Verified live API values for Eixample and Gràcia on 2026-12-30.
- [x] Seed and verify price history end to end: validated 930 current DynamoDB decisions, published them to Kafka, wrote 930 distinct decisions to Iceberg/S3, and confirmed the consumer checkpoint reached Kafka end offset 157148. The API returns the seeded point for `APT-001` on 2027-01-28.
- [x] Add a Kafka-to-PostgreSQL projection for the apartment chart and compare the latest two same-apartment, same-night decisions. The chart and direction/amount render from this table; with only one seeded point, the UI correctly shows no change yet.
- [x] Verify a newly calculated price flows through the patched Flink sink into both DynamoDB and S3. On 2027-01-01 the v4 recovery produced fresh DynamoDB/API prices for all 30 apartments. The S3 consumer resumed from offset 172242, persisted through offset 188323, and matched Kafka's log end; a PyIceberg scan loaded the updated table and read a row. The previously failing manifest could be read by both AWS CLI and PyArrow with fresh role credentials. The market simulator remains paused while the next throughput check is planned.
- [x] Measure the Bronze sink with bounded synthetic market input and batch 1,500. In the 2027-01-01 cadence A/B run, the reduced profile emitted 152 market records/minute and 532 decisions/minute; the full-frequency control emitted 576 and 914. Bronze caught up to offset 212755 after the control and to 213691 during the final reduced-profile check. No Kafka records were purged. Details: [apartment frequency measurement log](../reports/2027-01-01-apartment-frequency-measurement.md).
- [x] Apply a lower demo cadence: two representative market segments per tick and the other 16 every fifth tick. The two chosen apartments per city share their segment with other units, so 16 apartments receive normal updates and 14 receive slower updates. Current seed has Barcelona and Madrid, with no Valencia units.
- [ ] Isolate the normal cadence to exactly two apartments per city. The current market event key is a segment, not an apartment; this needs an explicit event-contract and pricing-engine design.
- [x] Recover the UI price-history projector after its Kafka commit failure; it is running and caught up to offset 200323.
- [x] Record the required patched Flink submit overlay: include `compose.price-history.yml` when submitting `pms-price-engine`, so the submitter serializes the patched Kafka-to-DynamoDB sink.
- [ ] Measure full-stack sustained load with both Flink jobs active. The TaskManager used 85–86% of its 3-GiB limit with no injected traffic, above the 80% guardrail. Reduce PyFlink worker memory or decide on more TaskManager capacity before another full-stack load test.
- [ ] Archive five-minute market windows and the PMS booking/cost events for cold performance metrics. They remain hot in DynamoDB/PostgreSQL and are not part of the current S3 price-decision dataset.
- [ ] Connect S3/Iceberg history to long-range charts and future dbt/MetricFlow models. The current chart reads the recent PostgreSQL projection; Kafka retention is limited to 24 hours or 2 GiB.
