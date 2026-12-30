"""Read and project retained Kafka price decisions for the RMS UI."""
from app.infrastructure.postgres import db


def apartment_price_history(property_manager_id, apartment_id, target_date, limit):
    with db() as conn:
        rows = conn.execute(
            """SELECT h.decided_at, h.suggested_price_eur
               FROM pms.price_decision_history h
               JOIN pms.accommodation a USING (apartment_id)
               WHERE a.property_manager_id=%s AND h.apartment_id=%s AND h.target_date=%s
               ORDER BY h.decided_at DESC, h.decision_id DESC LIMIT %s""",
            (property_manager_id, apartment_id, target_date, limit),
        ).fetchall()
    return list(reversed(rows))
