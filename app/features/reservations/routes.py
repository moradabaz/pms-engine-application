"""HTTP contract for manager initiated reservations."""
import psycopg
from fastapi import APIRouter, HTTPException, Query
from . import repository
from .schemas import Reservation

router = APIRouter()


@router.post('/api/reservations', status_code=201)
def create_reservation(r: Reservation):
    try:
        row = repository.create(r)
    except psycopg.errors.ExclusionViolation as exc:
        raise HTTPException(409, 'The apartment is already booked for those dates') from exc
    if not row:
        raise HTTPException(404, 'Apartment not found in this portfolio')
    return row


@router.post('/api/reservations/{reservation_id}/cancel')
def cancel_reservation(reservation_id: str, property_manager_id: int = Query(gt=0)):
    try:
        row = repository.cancel(reservation_id, property_manager_id)
    except psycopg.errors.InvalidTextRepresentation as exc:
        raise HTTPException(400, 'Invalid reservation identifier') from exc
    if not row:
        raise HTTPException(404, 'Active reservation not found')
    return row
