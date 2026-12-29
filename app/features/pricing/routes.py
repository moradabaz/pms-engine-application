"""HTTP contract for manager pricing settings."""
from fastapi import APIRouter, HTTPException
from . import repository
from .schemas import Strategy, Override

router = APIRouter()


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
