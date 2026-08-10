"""Pydantic v2 models for accounts."""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class AccountCreate(BaseModel):
    owner_id: str = Field(min_length=1, max_length=64)
    currency: str = Field(min_length=3, max_length=3)
    initial_balance: float = Field(ge=0, default=0.0)


class AccountResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    owner_id: str
    balance: float
    currency: str
    status: str
    created_at: Optional[datetime] = None
