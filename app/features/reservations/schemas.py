from datetime import date, datetime, timezone
from decimal import Decimal
from pydantic import BaseModel, Field, model_validator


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

