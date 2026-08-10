"""Persistence for saga state (the ``sagas`` table).

The orchestrator persists the saga row and its current step/status after every
transition so a crash can be recovered. Completed steps are recorded in the
``context`` JSON so re-running an already-completed step is a no-op (idempotency).
"""

from __future__ import annotations

from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession

from db.models import Saga


class SagaRepository:
    async def create(self, db: AsyncSession, ctx: dict) -> Saga:
        saga = Saga(
            saga_type=ctx.get("saga_type", "payment"),
            current_step="start",
            status="running",
            context={"steps": [], "error": None, **ctx},
        )
        db.add(saga)
        await db.commit()
        await db.refresh(saga)
        return saga

    async def mark_step(self, db: AsyncSession, saga_id: str, step_name: str,
                        status: str, error: Optional[str] = None) -> None:
        saga = await db.get(Saga, saga_id)
        if saga is None:
            return
        ctx = dict(saga.context)
        steps = list(ctx.get("steps", []))
        steps.append({"step": step_name, "status": status, "error": error})
        ctx["steps"] = steps
        if status == "failed":
            ctx["error"] = error
        saga.current_step = step_name
        saga.status = "failed" if status == "failed" else "running"
        saga.context = ctx
        await db.commit()

    async def complete(self, db: AsyncSession, saga_id: str, ctx: dict) -> None:
        saga = await db.get(Saga, saga_id)
        if saga is None:
            return
        saga.status = "completed"
        saga.current_step = "complete"
        saga.context = dict(ctx)
        await db.commit()

    async def fail(self, db: AsyncSession, saga_id: str, error: str) -> None:
        saga = await db.get(Saga, saga_id)
        if saga is None:
            return
        ctx = dict(saga.context)
        ctx["error"] = error
        saga.status = "failed"
        saga.current_step = "failed"
        saga.context = ctx
        await db.commit()

    async def get_by_id(self, db: AsyncSession, saga_id: str) -> Optional[Saga]:
        return await db.get(Saga, saga_id)
