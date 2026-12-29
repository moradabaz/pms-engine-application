from datetime import date, datetime, timezone
from decimal import Decimal
from pydantic import BaseModel, Field, model_validator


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

