"""Pydantic v2 models for payments."""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class PaymentCreate(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=255)
    source_account_id: str
    destination_account_id: str
    amount: float = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    priority: int = Field(ge=0, le=3, default=1)


class PaymentResponse(BaseModel):
    transaction_id: str
    status: str
    amount: float
    currency: str
    created_at: Optional[datetime] = None
    saga_id: Optional[str] = None


class PaymentStatusResponse(BaseModel):
    transaction_id: str
    status: str
    amount: float
    created_at: Optional[datetime] = None
    saga_id: Optional[str] = None
