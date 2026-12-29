"""Readiness endpoint for the demo API."""
from fastapi import APIRouter
from app.infrastructure import dynamodb
from app.infrastructure.postgres import db

router = APIRouter()


@router.get('/api/health')
def health():
    with db() as conn:
        conn.execute('SELECT 1')
    return {'status': 'ok', 'pricing_engine': 'configured' if dynamodb.configured() else 'not connected'}
