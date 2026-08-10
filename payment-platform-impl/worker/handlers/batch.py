"""P3 handler: batch/report processing.

Low-priority background work. For this implementation it records a batch run and
emits an analytics outbox event. Runs only when higher-priority queues are empty.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.logging import emit, get_logger

logger = get_logger("worker.handler.batch")


class BatchHandler:
    type = "batch"

    async def handle(self, job: dict, db: AsyncSession) -> dict:
        payload = job["payload"]
        batch_id = payload.get("batch_id", uuid.uuid4().hex)

        emit(logger, "batch_started", job_id=job["job_id"], batch_id=batch_id)

        await db.execute(
            text("INSERT INTO outbox (id, aggregate_id, event_type, payload, status) "
                 "VALUES (:id, :agg, 'batch.processed', :payload, 'pending')"),
            {"id": uuid.uuid4().hex, "agg": batch_id,
             "payload": '{"batch_id":"%s","kind":"%s"}' % (batch_id, payload.get("kind", "report"))},
        )
        await db.commit()

        emit(logger, "batch_completed", job_id=job["job_id"], batch_id=batch_id)
        return {"status": "batched"}
