"""P1 handler: standard payment processing via the payment saga."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from saga.orchestrator import SagaOrchestrator
from shared.logging import emit, get_logger

logger = get_logger("worker.handler.process_payment")


class ProcessPaymentHandler:
    type = "process_payment"

    def __init__(self) -> None:
        self.orchestrator = SagaOrchestrator()

    async def handle(self, job: dict, db: AsyncSession) -> dict:
        payload = job["payload"]
        emit(logger, "process_payment_started", job_id=job["job_id"],
             transaction_id=payload.get("transaction_id"))
        ctx = {
            "saga_type": "payment",
            "transaction_id": payload["transaction_id"],
            "source_account_id": payload["source_account_id"],
            "destination_account_id": payload["destination_account_id"],
            "amount": float(payload["amount"]),
            "currency": payload["currency"],
            "priority": 1,
        }
        await self.orchestrator.execute(ctx, db)
        emit(logger, "process_payment_completed", job_id=job["job_id"],
             transaction_id=payload.get("transaction_id"))
        return {"status": "completed"}
