"""HTTP contract for operational and market dashboard metrics."""
from fastapi import APIRouter, HTTPException, Query
from app.infrastructure import dynamodb
from . import repository

router = APIRouter()


@router.get('/api/operational-metrics')
def operational_metrics(property_manager_id: int = Query(gt=0)):
    """Demo indicators, explicitly not a recognised-revenue or profit calculation."""
    return repository.operational_metrics(property_manager_id)


@router.get('/api/market-pulse')
def market_pulse(property_manager_id: int = Query(gt=0)):
    """Recent segment-level market observations, not the portfolio price average."""
    segments = repository.portfolio_segments(property_manager_id)
    if not dynamodb.configured():
        return {'segments': [], 'connected': False}
    try:
        result = dynamodb.market_windows(segments)
    except Exception as exc:
        raise HTTPException(503, 'Could not retrieve market metrics from DynamoDB') from exc
    return {'segments': result, 'connected': True}
