"""HTTP contract for manager pricing settings."""
from datetime import date
from fastapi import APIRouter, HTTPException, Query
from . import repository
from . import history_repository
from .schemas import Strategy, Override

router = APIRouter()


@router.get('/api/apartments/{apartment_id}/price-history')
def price_history(
    apartment_id: str,
    property_manager_id: int = Query(gt=0),
    target_date: date = Query(),
    limit: int = Query(default=30, ge=2, le=96),
):
    try:
        points = history_repository.apartment_price_history(
            property_manager_id, apartment_id, target_date, limit
        )
    except Exception as exc:
        raise HTTPException(503, 'Could not retrieve price history') from exc
    return {'apartment_id': apartment_id, 'target_date': target_date, 'points': points}


@router.post('/api/apartments/{apartment_id}/strategy', status_code=201)
def update_strategy(apartment_id: str, strategy: Strategy):
    row = repository.create_strategy(apartment_id, strategy)
    if not row:
        raise HTTPException(404, 'Apartment not found in this portfolio')
    return row


@router.post('/api/apartments/{apartment_id}/override', status_code=201)
def set_override(apartment_id: str, override: Override):
    row = repository.save_override(apartment_id, override)
    if not row:
        raise HTTPException(404, 'Apartment not found in this portfolio')
    return row
