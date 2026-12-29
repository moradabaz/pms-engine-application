"""PMS demo API. Tenant selection is a demo convenience, not authentication."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import os

import boto3
from boto3.dynamodb.conditions import Key
import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator
from psycopg.rows import dict_row

app = FastAPI(title='PMS demo', version='0.1.0')
app.mount('/static', StaticFiles(directory=Path(__file__).parent / 'static'), name='static')


def db():
    return psycopg.connect(os.environ['DATABASE_URL'], row_factory=dict_row)


class Reservation(BaseModel):
    property_manager_id: int = Field(gt=0)
    apartment_id: str = Field(min_length=1, max_length=80)
    check_in: date
    check_out: date
    guests: int = Field(ge=1, le=50)
    channel: str = Field(pattern=r'^(airbnb|booking|vrbo|direct)$')
    revenue_eur: Decimal = Field(ge=0, max_digits=10, decimal_places=2)

    @model_validator(mode='after')
    def valid_dates(self):
        if self.check_out <= self.check_in or (self.check_out - self.check_in).days > 365:
            raise ValueError('Check-out must be after check-in and the stay cannot exceed 365 nights.')
        return self


class Strategy(BaseModel):
    property_manager_id: int = Field(gt=0)
    target_margin: Decimal = Field(ge=0, lt=1)
    competitiveness_discount: Decimal = Field(ge=0, lt=1)


class Override(BaseModel):
    property_manager_id: int = Field(gt=0)
    target_date: date
    override_price_eur: Decimal = Field(ge=0, max_digits=10, decimal_places=2)
    reason: str = Field(min_length=1, max_length=200)
    authorized_by: str = Field(min_length=1, max_length=100)
    valid_until: datetime

    @model_validator(mode='after')
    def future_expiry(self):
        if self.valid_until.tzinfo is None or self.valid_until <= datetime.now(timezone.utc):
            raise ValueError('Provide a future expiry including a time zone')
        return self


@app.get('/')
def index():
    return FileResponse(Path(__file__).parent / 'static/index.html')


@app.get('/api/health')
def health():
    with db() as conn:
        conn.execute('SELECT 1')
    return {'status': 'ok', 'pricing_engine': 'not connected' if not os.getenv('PMS_DYNAMODB_ENDPOINT') else 'configured'}


@app.get('/api/portfolios')
def portfolios():
    with db() as conn:
        return conn.execute('SELECT property_manager_id, company_name FROM pms.property_manager ORDER BY property_manager_id').fetchall()


@app.get('/api/overview')
def overview(property_manager_id: int = Query(gt=0)):
    with db() as conn:
        return conn.execute("""SELECT
            (SELECT count(*) FROM pms.accommodation WHERE property_manager_id=%s) AS apartments,
            (SELECT count(*) FROM pms.reservation WHERE property_manager_id=%s AND status='confirmed' AND check_out > current_date) AS confirmed_reservations,
            (SELECT count(*) FROM pms.reservation WHERE property_manager_id=%s AND status='cancelled') AS cancelled_reservations""",
            (property_manager_id, property_manager_id, property_manager_id)).fetchone()


@app.get('/api/apartments')
def apartments(property_manager_id: int = Query(gt=0), offset: int = Query(default=0, ge=0), limit: int = Query(default=10, ge=1, le=10)):
    with db() as conn:
        return conn.execute('''SELECT a.apartment_id, a.name, a.latitude, a.longitude, s.city, s.neighborhood
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY a.apartment_id LIMIT %s OFFSET %s''',
            (property_manager_id, limit, offset)).fetchall()


def price_matches_current_settings(item, current_strategy_version, current_override):
    """Hide recommendations known to use an obsolete strategy or override.

    This is a demo guard, not proof that all cost, booking and market inputs are fresh.
    """
    calculation = item.get('calculation') or {}
    try:
        now = datetime.now(timezone.utc)
        max_age = int(os.getenv('PMS_PRICE_MAX_AGE_SECONDS', '300'))
        for timestamp in (item['decided_at'], item['market_inputs']['collected_at']):
            age = (now - datetime.fromisoformat(timestamp.replace('Z', '+00:00'))).total_seconds()
            if age < -30 or age > max_age:
                return False
    except (KeyError, ValueError, TypeError, OverflowError):
        return False
    if current_strategy_version is None or calculation.get('pricing_strategy_version') != current_strategy_version:
        return False
    # The upstream floor formula divides by (1 - percentage costs - target
    # margin). A non-positive denominator cannot produce a safe floor.
    # This display guard does not replace input validation or engine fixes.
    try:
        rate = Decimal(str(item['cost_inputs']['p']))
        margin = Decimal(str(calculation['target_margin']))
        floor = Decimal(str(calculation['profitable_floor_eur']))
        suggested = Decimal(str(item['output']['suggested_price_eur']))
        if not all(x.is_finite() for x in (rate, margin, floor, suggested)):
            return False
        if min(rate, margin, floor, suggested) < 0 or rate + margin >= 1:
            return False
        if not calculation.get('manual_override') and suggested < floor:
            return False
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return False
    applied = calculation.get('manual_override')
    if current_override is None:
        return applied is None
    if not applied:
        return False
    try:
        return (Decimal(str(applied['override_price_eur'])) == current_override['override_price_eur']
                and suggested == current_override['override_price_eur']
                and applied['reason'] == current_override['reason']
                and applied['authorized_by'] == current_override['authorized_by']
                and datetime.fromisoformat(applied['valid_until'].replace('Z', '+00:00')) == current_override['valid_until'])
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return False


@app.get('/api/calendar')
def calendar(property_manager_id: int = Query(gt=0), start: date = Query(), nights: int = Query(default=7, ge=1, le=31), offset: int = Query(default=0, ge=0)):
    end = start + timedelta(days=nights)
    with db() as conn:
        units = conn.execute('''SELECT a.apartment_id, a.name, a.latitude, a.longitude, s.city, s.neighborhood
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY a.apartment_id LIMIT 10 OFFSET %s''', (property_manager_id, offset)).fetchall()
        total = conn.execute('SELECT count(*) AS total FROM pms.accommodation WHERE property_manager_id=%s', (property_manager_id,)).fetchone()['total']
        ids = [row['apartment_id'] for row in units]
        reservations = conn.execute('''SELECT reservation_id, apartment_id, check_in, check_out, revenue_eur, status, channel, guests, source
          FROM pms.reservation WHERE property_manager_id=%s AND apartment_id=ANY(%s) AND status='confirmed'
          AND check_in < %s AND check_out > %s''', (property_manager_id, ids, end, start)).fetchall()
        strategies = {r['apartment_id']: r['version'] for r in conn.execute('''SELECT apartment_id, max(version) AS version
            FROM pms.pricing_strategies WHERE apartment_id=ANY(%s) GROUP BY apartment_id''', (ids,)).fetchall()}
        overrides = {(r['apartment_id'], r['target_date'].isoformat()): r for r in conn.execute('''SELECT * FROM pms.manual_overrides
            WHERE apartment_id=ANY(%s) AND target_date >= %s AND target_date < %s AND valid_until > now()''', (ids, start, end)).fetchall()}
    endpoint = os.getenv('PMS_DYNAMODB_ENDPOINT')
    prices = {}
    if endpoint and ids:
        dynamo = boto3.resource('dynamodb', endpoint_url=endpoint, region_name=os.getenv('AWS_DEFAULT_REGION', 'eu-west-1'))
        table = dynamo.Table(os.getenv('PMS_PRICE_TABLE', 'price_decision'))
        try:
            for apartment_id in ids:
                query = {'KeyConditionExpression': Key('apartment_id').eq(apartment_id) &
                         Key('target_date').between(start.isoformat(), (end - timedelta(days=1)).isoformat())}
                while True:
                    response = table.query(**query)
                    for item in response.get('Items', []):
                        current_override = overrides.get((apartment_id, item['target_date']))
                        if price_matches_current_settings(item, strategies.get(apartment_id), current_override):
                            prices[f"{apartment_id}|{item['target_date']}"] = item
                    if 'LastEvaluatedKey' not in response:
                        break
                    query['ExclusiveStartKey'] = response['LastEvaluatedKey']
        except Exception as exc:
            raise HTTPException(503, 'Could not retrieve prices from DynamoDB') from exc
    return {'start': start, 'nights': nights, 'apartments': units, 'reservations': reservations, 'prices': prices, 'pricing_connected': bool(endpoint), 'total_apartments': total}


@app.get('/api/operational-metrics')
def operational_metrics(property_manager_id: int = Query(gt=0)):
    """Demo indicators, explicitly not a recognised-revenue or profit calculation."""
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


@app.get('/api/market-pulse')
def market_pulse(property_manager_id: int = Query(gt=0)):
    """Recent segment-level market observations, not the portfolio price average."""
    with db() as conn:
        segments = conn.execute("""SELECT DISTINCT s.city, s.neighborhood, s.property_type, s.bedrooms
            FROM pms.accommodation a JOIN public.apartment_market_segments s USING (apartment_id)
            WHERE a.property_manager_id=%s ORDER BY s.city, s.neighborhood, s.property_type, s.bedrooms
            LIMIT 50""", (property_manager_id,)).fetchall()
    endpoint = os.getenv('PMS_DYNAMODB_ENDPOINT')
    if not endpoint:
        return {'segments': [], 'connected': False}
    table = boto3.resource('dynamodb', endpoint_url=endpoint,
                           region_name=os.getenv('AWS_DEFAULT_REGION', 'eu-west-1')).Table('market_pulse_5min')
    result = []
    try:
        for segment in segments:
            key = f"{segment['city']}/{segment['neighborhood']}|{segment['property_type']}|{segment['bedrooms']}"
            response = table.query(KeyConditionExpression=Key('segment_key').eq(key), ScanIndexForward=False, Limit=12)
            result.append({**segment, 'windows': response.get('Items', [])})
    except Exception as exc:
        raise HTTPException(503, 'Could not retrieve market metrics from DynamoDB') from exc
    return {'segments': result, 'connected': True}


@app.post('/api/reservations', status_code=201)
def create_reservation(r: Reservation):
    try:
        with db() as conn:
            exists = conn.execute('SELECT 1 FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE', (r.property_manager_id, r.apartment_id)).fetchone()
            if not exists:
                raise HTTPException(404, 'Apartment not found in this portfolio')
            return conn.execute('''INSERT INTO pms.reservation (property_manager_id, apartment_id, check_in, check_out, guests, channel, revenue_eur)
                VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING *''',
                (r.property_manager_id, r.apartment_id, r.check_in, r.check_out, r.guests, r.channel, r.revenue_eur)).fetchone()
    except psycopg.errors.ExclusionViolation as exc:
        raise HTTPException(409, 'The apartment is already booked for those dates') from exc


@app.post('/api/reservations/{reservation_id}/cancel')
def cancel_reservation(reservation_id: str, property_manager_id: int = Query(gt=0)):
    try:
        with db() as conn:
            row = conn.execute('''UPDATE pms.reservation SET status='cancelled', version=version+1, updated_at=now()
                WHERE reservation_id=%s AND property_manager_id=%s AND status='confirmed' RETURNING *''', (reservation_id, property_manager_id)).fetchone()
            if not row:
                raise HTTPException(404, 'Active reservation not found')
            return row
    except psycopg.errors.InvalidTextRepresentation as exc:
        raise HTTPException(400, 'Invalid reservation identifier') from exc


@app.post('/api/apartments/{apartment_id}/strategy', status_code=201)
def update_strategy(apartment_id: str, strategy: Strategy):
    with db() as conn:
        row = conn.execute('SELECT apartment_id FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE', (strategy.property_manager_id, apartment_id)).fetchone()
        if not row:
            raise HTTPException(404, 'Apartment not found in this portfolio')
        return conn.execute('''INSERT INTO pms.pricing_strategies (apartment_id, version, target_margin, competitiveness_discount)
          SELECT %s, COALESCE(MAX(version),0)+1, %s, %s FROM pms.pricing_strategies WHERE apartment_id=%s RETURNING *''',
          (apartment_id, strategy.target_margin, strategy.competitiveness_discount, apartment_id)).fetchone()


@app.post('/api/apartments/{apartment_id}/override', status_code=201)
def set_override(apartment_id: str, override: Override):
    with db() as conn:
        row = conn.execute('SELECT apartment_id FROM pms.accommodation WHERE property_manager_id=%s AND apartment_id=%s FOR UPDATE', (override.property_manager_id, apartment_id)).fetchone()
        if not row:
            raise HTTPException(404, 'Apartment not found in this portfolio')
        row = conn.execute("""INSERT INTO pms.manual_overrides
            (apartment_id, target_date, override_price_eur, reason, authorized_by, valid_until)
            VALUES (%s,%s,%s,%s,%s,%s)
            ON CONFLICT (apartment_id, target_date) DO UPDATE SET
            override_price_eur=EXCLUDED.override_price_eur, reason=EXCLUDED.reason,
            authorized_by=EXCLUDED.authorized_by, valid_until=EXCLUDED.valid_until, updated_at=now()
            RETURNING *""", (apartment_id, override.target_date, override.override_price_eur,
            override.reason, override.authorized_by, override.valid_until)).fetchone()
        conn.execute("""INSERT INTO pms.manual_override_audit
            (apartment_id, target_date, override_price_eur, reason, authorized_by, valid_until)
            VALUES (%s,%s,%s,%s,%s,%s)""", (apartment_id, override.target_date,
            override.override_price_eur, override.reason, override.authorized_by, override.valid_until))
        return row
