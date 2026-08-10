"""Orchestration-based saga coordinator.

Executes the payment steps in order, persists saga state after every step, and on
failure runs the compensating transactions in reverse. Idempotent: if a saga has
already completed, execution is a no-op; each step also skips if its work was
already applied (tracked in ``ctx``).
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from saga.repository import SagaRepository
from saga.steps import PAYMENT_STEPS
from shared.logging import emit, get_logger

logger = get_logger("saga.orchestrator")


class SagaOrchestrator:
    def __init__(self, repository: SagaRepository | None = None) -> None:
        self.repository = repository or SagaRepository()

    async def execute(self, ctx: dict, db: AsyncSession) -> dict:
        ctx.setdefault("transaction_id", uuid.uuid4().hex)
        transaction_id = ctx["transaction_id"]

        existing = await self._transaction_completed(db, transaction_id)
        if existing:
            emit(logger, "saga_already_completed", transaction_id=transaction_id)
            return {"status": "completed", "idempotent": True}

        saga = await self.repository.create(db, ctx)
        saga_id = saga.id
        # Link the transaction to its saga for the GET /payments/{id} view.
        await db.execute(
            text("UPDATE transactions SET saga_id = :sid, updated_at = CURRENT_TIMESTAMP WHERE id = :tid"),
            {"sid": saga_id, "tid": transaction_id},
        )
        await db.commit()
        emit(logger, "saga_started", saga_id=saga_id, transaction_id=transaction_id)

        completed: list = []
        try:
            for index, step in enumerate(PAYMENT_STEPS, start=1):
                await self.repository.mark_step(db, saga_id, step.name, "running")
                await step.run(ctx, db)
                await self.repository.mark_step(db, saga_id, step.name, "done")
                completed.append(step)
                emit(logger, "saga_step_done", saga_id=saga_id, step=step.name)

            await self._mark_transaction(db, transaction_id, "completed")
            await self.repository.complete(db, saga_id, ctx)
            emit(logger, "saga_completed", saga_id=saga_id, transaction_id=transaction_id)
            return {"status": "completed", "saga_id": saga_id}

        except Exception as exc:  # noqa: BLE001
            emit(logger, "saga_failed_starting_compensation", saga_id=saga_id,
                 transaction_id=transaction_id, error=str(exc))
            for step in reversed(completed):
                try:
                    await step.compensate(ctx, db)
                    emit(logger, "saga_compensation_done", saga_id=saga_id, step=step.name)
                except Exception as comp_exc:  # noqa: BLE001
                    emit(logger, "saga_compensation_failed", saga_id=saga_id,
                         step=step.name, error=str(comp_exc), level="error")
            await self._mark_transaction(db, transaction_id, "failed")
            await self.repository.fail(db, saga_id, str(exc))
            raise

    async def _transaction_completed(self, db: AsyncSession, transaction_id: str) -> bool:
        result = await db.execute(
            text("SELECT status FROM transactions WHERE id = :id"),
            {"id": transaction_id},
        )
        row = result.first()
        return bool(row and row[0] in ("completed", "failed"))

    async def _mark_transaction(self, db: AsyncSession, transaction_id: str,
                                status: str) -> None:
        await db.execute(
            text("UPDATE transactions SET status = :status, updated_at = CURRENT_TIMESTAMP "
                 "WHERE id = :id"),
            {"status": status, "id": transaction_id},
        )
        await db.commit()


async def recover_stuck_sagas(db, timeout_seconds: float = 300.0) -> list:
    """Mark long-running sagas as failed (orphan recovery)."""
    from datetime import datetime, timedelta, timezone

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=timeout_seconds)
    result = await db.execute(
        text("SELECT id FROM sagas WHERE status = 'running' AND updated_at < :cutoff"),
        {"cutoff": cutoff},
    )
    ids = [row[0] for row in result.fetchall()]
    for saga_id in ids:
        await SagaRepository().fail(db, saga_id, "saga timed out")
        emit(logger, "saga_recovered_timeout", saga_id=saga_id)
    return ids


def _run_recovery() -> None:
    """Standalone saga recovery: periodically mark stuck sagas failed."""
    import asyncio
    import signal

    from db.connection import get_sessionmaker
    from shared.config import get_settings

    settings = get_settings()
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()

    async def _loop():
        while not stop.is_set():
            async with get_sessionmaker()() as db:
                await recover_stuck_sagas(db)
            try:
                await asyncio.wait_for(stop.wait(), timeout=60.0)
            except asyncio.TimeoutError:
                continue

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    emit(logger, "saga_recovery_started")
    loop.run_until_complete(_loop())


if __name__ == "__main__":  # pragma: no cover
    _run_recovery()
