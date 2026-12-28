INSERT INTO pms.property_manager (property_manager_id, company_name) VALUES
    (1, 'Barcelona Homes'), (2, 'Madrid Stays');
INSERT INTO pms.accommodation (apartment_id, property_manager_id, name)
SELECT format('APT-%s', lpad(i::text, 3, '0')), CASE WHEN i <= 15 THEN 1 ELSE 2 END,
       format('Apartamento %s', lpad(i::text, 2, '0'))
FROM generate_series(1, 30) AS i;
INSERT INTO public.apartment_market_segments
    (apartment_id, apartment_reference, city, neighborhood, property_type, bedrooms)
SELECT apartment_id, apartment_id,
       CASE WHEN property_manager_id = 1 THEN 'Barcelona' ELSE 'Madrid' END,
       CASE WHEN property_manager_id = 1 THEN 'Eixample' ELSE 'Centro' END,
       'apartment', 1
FROM pms.accommodation;
INSERT INTO pms.pricing_strategies (apartment_id, version, target_margin, competitiveness_discount)
SELECT apartment_id, 1, 0.20, 0.05 FROM pms.accommodation;
