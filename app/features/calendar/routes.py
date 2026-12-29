from datetime import date, timedelta
from fastapi import APIRouter, HTTPException, Query
from .repository import load_calendar
from app.infrastructure import dynamodb
from app.features.pricing.guard import price_matches_current_settings

router = APIRouter()


@router.get('/api/calendar')
def calendar(property_manager_id: int = Query(gt=0), start: date = Query(), nights: int = Query(default=7, ge=1, le=31), offset: int = Query(default=0, ge=0)):
    end = start + timedelta(days=nights)
    units, total, reservations, strategies, overrides = load_calendar(property_manager_id, start, end, offset)
    ids = [unit['apartment_id'] for unit in units]
    prices = {}
    if dynamodb.configured() and ids:
        try:
            for item in dynamodb.price_decisions(ids, start, end):
                apartment_id = item['apartment_id']
                current_override = overrides.get((apartment_id, item['target_date']))
                if price_matches_current_settings(item, strategies.get(apartment_id), current_override):
                    prices[f"{apartment_id}|{item['target_date']}"] = item
        except Exception as exc:
            raise HTTPException(503, 'Could not retrieve prices from DynamoDB') from exc
    return {'start': start, 'nights': nights, 'apartments': units, 'reservations': reservations, 'prices': prices, 'pricing_connected': dynamodb.configured(), 'total_apartments': total}

