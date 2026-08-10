"""Payment business logic: validate, persist, enqueue, and query payments."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.payment import PaymentCreate
from api.services.account_service import AccountService
from db.models import Transaction
from shared.exceptions import (
    AccountInactiveError,
    CurrencyMismatchError,
    InsufficientFundsError,
    NotFoundError,
)
from worker.scheduler import BaseBackend, create_task

# Map priority (0..3) to the handler that will process the job.
PRIORITY_TO_TYPE = {0: "authorize", 1: "process_payment", 2: "refund", 3: "batch"}


class PaymentService:
    def __init__(self) -> None:
        self.accounts = AccountService()

    async def create_payment(self, db: AsyncSession, scheduler: BaseBackend,
                             data: PaymentCreate) -> dict:
        # Idempotency: return existing result if this key was already accepted.
        existing = await self._find_by_idempotency(db, data.idempotency_key)
        if existing is not None:
            return self._to_response(existing)

        source = await self.accounts.get_account(db, data.source_account_id)
        dest = await self.accounts.get_account(db, data.destination_account_id)
        if source.status != "active":
            raise AccountInactiveError("source account is not active")
        if dest.status != "active":
            raise AccountInactiveError("destination account is not active")
        if source.currency != data.currency or dest.currency != data.currency:
            raise CurrencyMismatchError("currency mismatch")
        if float(source.balance) < data.amount:
            raise InsufficientFundsError("insufficient funds")

        transaction = Transaction(
            idempotency_key=data.idempotency_key,
            account_id=source.id,
            destination_account_id=dest.id,
            amount=float(data.amount),
            currency=data.currency,
            direction="debit",
            status="queued",
            priority=data.priority,
        )
        db.add(transaction)
        await db.commit()
        await db.refresh(transaction)

        # Enqueue the QoS job.
        task = create_task(
            priority=data.priority,
            idempotency_key=data.idempotency_key,
            payload={
                "type": PRIORITY_TO_TYPE[data.priority],
                "transaction_id": transaction.id,
                "source_account_id": source.id,
                "destination_account_id": dest.id,
                "amount": float(data.amount),
                "currency": data.currency,
                "priority": data.priority,
                "account_id": source.id,
            },
        )
        await scheduler.enqueue(task)

        return self._to_response(transaction)

    async def get_payment(self, db: AsyncSession, transaction_id: str) -> dict:
        transaction = await db.get(Transaction, transaction_id)
        if transaction is None:
            raise NotFoundError(f"transaction {transaction_id} not found")
        return self._to_response(transaction)

    async def _find_by_idempotency(self, db: AsyncSession, key: str) -> Transaction | None:
        result = await db.execute(
            select(Transaction).where(Transaction.idempotency_key == key)
        )
        return result.scalars().first()

    def _to_response(self, txn: Transaction) -> dict:
        return {
            "transaction_id": txn.id,
            "status": txn.status,
            "amount": float(txn.amount),
            "currency": txn.currency,
            "created_at": txn.created_at,
            "saga_id": txn.saga_id,
        }
