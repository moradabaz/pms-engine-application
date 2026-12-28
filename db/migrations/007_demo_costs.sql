-- Synthetic monthly property cost used only by the demo pricing engine.
INSERT INTO pms.cost_definitions
    (cost_definition_id, concept, scope, behavior, trigger, calculation_base, recurrence)
VALUES ('52c029c3-320d-4928-8279-1ca6f1c09001', 'maintenance', 'property', 'fixed', 'time', 'fixed_amount', 'monthly');
INSERT INTO pms.cost_allocation_rules (cost_definition_id, method)
VALUES ('52c029c3-320d-4928-8279-1ca6f1c09001', 'direct');
INSERT INTO pms.payment_lines
    (apartment_id, apartment_reference, cost_definition_id, description,
     billing_period_start, billing_period_end, amount_gross, vat_rate, payment_status, source)
SELECT apartment_id, apartment_id, '52c029c3-320d-4928-8279-1ca6f1c09001',
       'Synthetic monthly property operating cost', date_trunc('month', current_date)::date,
       (date_trunc('month', current_date) + interval '1 month - 1 day')::date,
       900 + (row_number() OVER (ORDER BY apartment_id) % 8) * 50, 0, 'paid', 'synthetic'
FROM pms.accommodation;
