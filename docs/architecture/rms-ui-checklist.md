# Bravo Manager RMS · first-cut UI checklist

Use this list to track the first-cut RMS UI and data work. Remove an item after it is implemented and verified; keep blocked data integrations listed with their dependency.

## Apartment price detail

- [x] Add a visual placeholder for price movement versus the previous recommendation.
- [x] Add a zone-average 15-minute metric slot and show an explicit unavailable state when no value is available.
- [x] Add an empty price-history chart area with an explicit unavailable state.
- [ ] Populate the zone average from three consecutive five-minute engine windows. **Blocked:** upstream DynamoDB rows expose `sample_count` (snapshot count), but not the aggregate `sample_size` weight needed to correctly combine weighted means. Extend the engine output or consume an authoritative 15-minute aggregate.
- [ ] Populate the apartment price trend from retained decision history in Kafka/S3. Current-price DynamoDB records do not provide the full historical series.
- [ ] Replace the movement placeholder with a green/red direction and amount once comparable recommendations for the same apartment and target night are available.
