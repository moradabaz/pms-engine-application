"""HTTP contract for portfolio views."""
from fastapi import APIRouter, Query
from . import repository

router = APIRouter()


@router.get('/api/portfolios')
def portfolios():
    return repository.list_portfolios()


@router.get('/api/overview')
def overview(property_manager_id: int = Query(gt=0)):
    return repository.get_overview(property_manager_id)


@router.get('/api/apartments')
def apartments(property_manager_id: int = Query(gt=0), offset: int = Query(default=0, ge=0), limit: int = Query(default=10, ge=1, le=10)):
    return repository.list_apartments(property_manager_id, offset, limit)
