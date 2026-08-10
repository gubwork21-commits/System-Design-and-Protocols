"""Payment endpoints: initiate and poll payments."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from api.dependencies import get_scheduler
from api.models.payment import PaymentCreate, PaymentResponse, PaymentStatusResponse
from api.services.payment_service import PaymentService
from db.connection import get_session
from worker.scheduler import BaseBackend

router = APIRouter(prefix="/payments", tags=["payments"])
service = PaymentService()


@router.post("", response_model=PaymentResponse, status_code=202)
async def create_payment(
    data: PaymentCreate,
    db: AsyncSession = Depends(get_session),
    scheduler: BaseBackend = Depends(get_scheduler),
) -> PaymentResponse:
    result = await service.create_payment(db, scheduler, data)
    return PaymentResponse(**result)


@router.get("/{transaction_id}", response_model=PaymentStatusResponse, status_code=200)
async def get_payment(transaction_id: str,
                      db: AsyncSession = Depends(get_session)) -> PaymentStatusResponse:
    result = await service.get_payment(db, transaction_id)
    return PaymentStatusResponse(**result)
