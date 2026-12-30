# Bravo Manager RMS · first-cut UI checklist

Use this list to track the first-cut RMS UI and data work. Remove an item after it is implemented and verified; keep blocked data integrations listed with their dependency.

## Apartment price detail

- [x] Add a visual placeholder for price movement versus the previous recommendation.
- [x] Add a zone-average 15-minute metric slot and show an explicit unavailable state when no value is available.
- [x] Add an empty price-history chart area with an explicit unavailable state.
- [x] Verify and deploy the weighted 15-minute zone average end to end. New engine windows emit `sample_size_total`; API combines three contiguous windows and maps the segment to apartment detail. Verified live API values for Eixample and Gràcia on 2026-12-30.
- [ ] Populate the apartment price trend from retained decision history in Kafka/S3. Current-price DynamoDB records do not provide the full historical series.
- [ ] Replace the movement placeholder with a green/red direction and amount once comparable recommendations for the same apartment and target night are available.
