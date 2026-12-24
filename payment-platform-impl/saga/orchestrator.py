"""
Orchestration-based Saga Coordinator.

Manages the sequential execution of payment operations and persists
the saga state after each step.

If an operation fails, previously completed steps are compensated
in reverse order.

Transactions that have already reached a terminal state are skipped
to maintain the existing idempotency behavior.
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
    """Coordinates payment saga execution and compensation."""

    def __init__(
        self,
        repository: SagaRepository | None = None,
    ) -> None:
        self.repository = repository or SagaRepository()

    async def execute(
        self,
        ctx: dict,
        db: AsyncSession,
    ) -> dict:
        """Execute payment steps and compensate on failure."""

        ctx.setdefault("transaction_id", uuid.uuid4().hex)
        transaction_id = ctx["transaction_id"]

        # Prevent re-execution of transactions in a terminal state.
        if await self._transaction_completed(db, transaction_id):
            emit(
                logger,
                "saga_already_completed",
                transaction_id=transaction_id,
            )

            return {
                "status": "completed",
                "idempotent": True,
            }

        # Create a new saga instance.
        saga = await self.repository.create(db, ctx)
        saga_id = saga.id

        # Associate the transaction with its corresponding saga.
        await db.execute(
            text(
                """
                UPDATE transactions
                SET saga_id = :sid,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = :tid
                """
            ),
            {
                "sid": saga_id,
                "tid": transaction_id,
            },
        )

        await db.commit()

        emit(
            logger,
            "saga_started",
            saga_id=saga_id,
            transaction_id=transaction_id,
        )

        completed_steps: list = []

        try:
            # Execute payment operations sequentially.
            for step in PAYMENT_STEPS:
                await self.repository.mark_step(
                    db,
                    saga_id,
                    step.name,
                    "running",
                )

                await step.run(ctx, db)

                await self.repository.mark_step(
                    db,
                    saga_id,
                    step.name,
                    "done",
                )

                completed_steps.append(step)

                emit(
                    logger,
                    "saga_step_done",
                    saga_id=saga_id,
                    step=step.name,
                )

            # Finalize the transaction and saga.
            await self._mark_transaction(
                db,
                transaction_id,
                "completed",
            )

            await self.repository.complete(db, saga_id, ctx)

            emit(
                logger,
                "saga_completed",
                saga_id=saga_id,
                transaction_id=transaction_id,
            )

            return {
                "status": "completed",
                "saga_id": saga_id,
            }

        except Exception as exc:  # noqa: BLE001
            emit(
                logger,
                "saga_failed_starting_compensation",
                saga_id=saga_id,
                transaction_id=transaction_id,
                error=str(exc),
            )

            # Roll back completed operations in reverse order.
            for step in reversed(completed_steps):
                try:
                    await step.compensate(ctx, db)

                    emit(
                        logger,
                        "saga_compensation_done",
                        saga_id=saga_id,
                        step=step.name,
                    )

                except Exception as comp_exc:  # noqa: BLE001
                    emit(
                        logger,
                        "saga_compensation_failed",
                        saga_id=saga_id,
                        step=step.name,
                        error=str(comp_exc),
                        level="error",
                    )

            # Record the transaction and saga failure.
            await self._mark_transaction(
                db,
                transaction_id,
                "failed",
            )

            await self.repository.fail(db, saga_id, str(exc))

            raise

    async def _transaction_completed(
        self,
        db: AsyncSession,
        transaction_id: str,
    ) -> bool:
        """Check whether a transaction has reached a terminal state."""

        result = await db.execute(
            text(
                """
                SELECT status
                FROM transactions
                WHERE id = :id
                """
            ),
            {"id": transaction_id},
        )

        transaction = result.first()

        return bool(
            transaction
            and transaction[0] in ("completed", "failed")
        )

    async def _mark_transaction(
        self,
        db: AsyncSession,
        transaction_id: str,
        status: str,
    ) -> None:
        """Update the transaction status and modification timestamp."""

        await db.execute(
            text(
                """
                UPDATE transactions
                SET status = :status,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = :id
                """
            ),
            {
                "status": status,
                "id": transaction_id,
            },
        )

        await db.commit()


async def recover_stuck_sagas(
    db,
    timeout_seconds: float = 300.0,
) -> list:
    """Identify and mark timed-out running sagas as failed."""

    from datetime import datetime, timedelta, timezone

    cutoff_time = datetime.now(timezone.utc) - timedelta(
        seconds=timeout_seconds
    )

    result = await db.execute(
        text(
            """
            SELECT id
            FROM sagas
            WHERE status = 'running'
              AND updated_at < :cutoff
            """
        ),
        {"cutoff": cutoff_time},
    )

    saga_ids = [row[0] for row in result.fetchall()]

    for saga_id in saga_ids:
        await SagaRepository().fail(
            db,
            saga_id,
            "saga timed out",
        )

        emit(
            logger,
            "saga_recovered_timeout",
            saga_id=saga_id,
        )

    return saga_ids


def _run_recovery() -> None:
    """Run the standalone periodic saga recovery service."""

    import asyncio
    import signal

    from db.connection import get_sessionmaker
    from shared.config import get_settings

    settings = get_settings()

    stop_event = asyncio.Event()
    event_loop = asyncio.new_event_loop()

    async def _loop():
        """Periodically recover timed-out sagas."""

        while not stop_event.is_set():
            async with get_sessionmaker()() as db:
                await recover_stuck_sagas(db)

            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=60.0,
                )

            except asyncio.TimeoutError:
                continue

    # Register graceful shutdown signal handlers.
    for shutdown_signal in (signal.SIGINT, signal.SIGTERM):
        try:
            event_loop.add_signal_handler(
                shutdown_signal,
                stop_event.set,
            )

        except NotImplementedError:
            pass

    emit(logger, "saga_recovery_started")

    event_loop.run_until_complete(_loop())


if __name__ == "__main__":  # pragma: no cover
    _run_recovery()
