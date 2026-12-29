"""Operational PMS reads for dashboard metrics."""
from app.infrastructure.postgres import db


def operational_metrics(property_manager_id):
    with db() as conn:
        return conn.execute("""WITH bounds AS (
                SELECT date_trunc('month', current_date)::date AS month_start,
                       (date_trunc('month', current_date) + interval '1 month')::date AS next_month
            )
            SELECT bounds.month_start, bounds.next_month,
                (SELECT COALESCE(sum(r.revenue_eur),0) FROM pms.reservation r
                 WHERE r.property_manager_id=%s AND r.status='confirmed'
                   AND r.check_in >= bounds.month_start AND r.check_in < bounds.next_month) AS booked_revenue_eur,
                (SELECT count(*) FROM pms.reservation r
                 WHERE r.property_manager_id=%s AND r.status='confirmed'
                   AND r.check_in >= bounds.month_start AND r.check_in < bounds.next_month) AS confirmed_bookings,
                (SELECT COALESCE(sum(p.amount_gross),0) FROM pms.payment_lines p
                 JOIN pms.accommodation a USING (apartment_id)
                 WHERE a.property_manager_id=%s AND p.billing_period_start >= bounds.month_start
                   AND p.billing_period_start < bounds.next_month) AS recorded_direct_costs_eur,
                (SELECT count(*) FROM pms.payment_lines p
                 JOIN pms.accommodation a USING (apartment_id)
                 WHERE a.property_manager_id=%s AND p.billing_period_start >= bounds.month_start
                   AND p.billing_period_start < bounds.next_month) AS cost_line_count
            FROM bounds""", (property_manager_id, property_manager_id, property_manager_id, property_manager_id)).fetchone()


def portfolio_segments(property_manager_id):
    with db() as conn:
        return conn.execute("""SELECT DISTINCT s.city, s.neighborhood, s.property_type, s.bedrooms
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY s.city, s.neighborhood, s.property_type, s.bedrooms
            LIMIT 50""", (property_manager_id,)).fetchall()
