-- Synthetic contract used for the demo. This is not a real management agreement.
INSERT INTO pms.owners (owner_id, owner_name) VALUES ('DEMO-OWNER', 'Demo Property Owner');
INSERT INTO pms.cost_definitions
    (cost_definition_id, concept, scope, behavior, trigger, calculation_base, recurrence, revenue_base, rate)
VALUES ('52c029c3-320d-4928-8279-1ca6f1c09002', 'owner_commission', 'booking', 'variable',
        'revenue', 'pct_adjusted_revenue', 'per_booking', 'total_revenue', 0.10);
INSERT INTO pms.cost_allocation_rules (cost_definition_id, method)
VALUES ('52c029c3-320d-4928-8279-1ca6f1c09002', 'direct');
INSERT INTO pms.owner_contracts (apartment_id, owner_id, cost_definition_id)
SELECT apartment_id, 'DEMO-OWNER', '52c029c3-320d-4928-8279-1ca6f1c09002'
FROM pms.accommodation;
