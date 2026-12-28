-- Coordinates are synthetic, approximate points for the demo, not verified addresses.
ALTER TABLE pms.accommodation
    ADD COLUMN latitude NUMERIC(9,6),
    ADD COLUMN longitude NUMERIC(9,6),
    ADD CONSTRAINT accommodation_coordinates_valid CHECK (
        (latitude IS NULL AND longitude IS NULL) OR
        (latitude IS NOT NULL AND longitude IS NOT NULL AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)
    );

CREATE TEMP TABLE demo_property_locations (
    apartment_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    city TEXT NOT NULL,
    neighborhood TEXT NOT NULL,
    latitude NUMERIC(9,6) NOT NULL,
    longitude NUMERIC(9,6) NOT NULL
) ON COMMIT DROP;

INSERT INTO demo_property_locations VALUES
('APT-001', 'Amber Courtyard', 'Barcelona', 'Eixample', 41.390210, 2.162110),
('APT-002', 'Modernist Corner', 'Barcelona', 'Eixample', 41.391420, 2.165120),
('APT-003', 'The Gallery Flat', 'Barcelona', 'Eixample', 41.393080, 2.160430),
('APT-004', 'Sunlit Passage', 'Barcelona', 'Eixample', 41.388670, 2.167210),
('APT-005', 'Linen House', 'Barcelona', 'Eixample', 41.394510, 2.164280),
('APT-006', 'Balcony on the Grid', 'Barcelona', 'Eixample', 41.389230, 2.158920),
('APT-007', 'Stone and Light', 'Barcelona', 'Eixample', 41.392710, 2.169310),
('APT-008', 'The Quiet Atelier', 'Barcelona', 'Eixample', 41.395170, 2.161530),
('APT-009', 'Gràcia Garden Loft', 'Barcelona', 'Gràcia', 41.403210, 2.156310),
('APT-010', 'Olive Tree Studio', 'Barcelona', 'Gràcia', 41.404310, 2.158520),
('APT-011', 'Terrace above the Square', 'Barcelona', 'Gràcia', 41.402190, 2.159410),
('APT-012', 'The Green Shutters', 'Barcelona', 'Gràcia', 41.405230, 2.154810),
('APT-013', 'Violet Courtyard', 'Barcelona', 'Gràcia', 41.406320, 2.157130),
('APT-014', 'Casa Willow', 'Barcelona', 'Gràcia', 41.401530, 2.155420),
('APT-015', 'The Gràcia Hideaway', 'Barcelona', 'Gràcia', 41.407120, 2.159620),
('APT-016', 'Golden Mile Retreat', 'Madrid', 'Centro', 40.417210, -3.702110),
('APT-017', 'The Bell Tower Flat', 'Madrid', 'Centro', 40.415320, -3.705240),
('APT-018', 'Royal Lane Loft', 'Madrid', 'Centro', 40.418530, -3.709210),
('APT-019', 'The Little Balcony', 'Madrid', 'Centro', 40.419610, -3.704420),
('APT-020', 'Copper Lantern House', 'Madrid', 'Centro', 40.413430, -3.707110),
('APT-021', 'Central Courtyard', 'Madrid', 'Centro', 40.416520, -3.710320),
('APT-022', 'The Bookbinder', 'Madrid', 'Centro', 40.420810, -3.700710),
('APT-023', 'The City Nest', 'Madrid', 'Centro', 40.414210, -3.701820),
('APT-024', 'Chamberí Green', 'Madrid', 'Chamberí', 40.433210, -3.701410),
('APT-025', 'Maple Terrace', 'Madrid', 'Chamberí', 40.434620, -3.697220),
('APT-026', 'The Sunroom', 'Madrid', 'Chamberí', 40.431530, -3.704310),
('APT-027', 'Blue Door Residence', 'Madrid', 'Chamberí', 40.436210, -3.700120),
('APT-028', 'Chamberí Studio', 'Madrid', 'Chamberí', 40.432810, -3.695310),
('APT-029', 'Garden Walk Flat', 'Madrid', 'Chamberí', 40.437120, -3.703210),
('APT-030', 'The Chestnut Apartment', 'Madrid', 'Chamberí', 40.430620, -3.699430);

-- Change only the original demo names and locations, leaving user edits intact.
UPDATE pms.accommodation AS accommodation
SET name = CASE
        WHEN accommodation.name = 'Apartment ' || right(demo.apartment_id, 2)
        THEN demo.name ELSE accommodation.name END,
    latitude = COALESCE(accommodation.latitude, demo.latitude),
    longitude = COALESCE(accommodation.longitude, demo.longitude)
FROM demo_property_locations AS demo
WHERE accommodation.apartment_id = demo.apartment_id;

UPDATE public.apartment_market_segments AS segment
SET neighborhood = demo.neighborhood, updated_at = now()
FROM demo_property_locations AS demo
WHERE segment.apartment_id = demo.apartment_id
  AND segment.city = demo.city
  AND ((segment.city = 'Barcelona' AND segment.neighborhood = 'Eixample')
    OR (segment.city = 'Madrid' AND segment.neighborhood = 'Centro'))
  AND segment.neighborhood <> demo.neighborhood;
