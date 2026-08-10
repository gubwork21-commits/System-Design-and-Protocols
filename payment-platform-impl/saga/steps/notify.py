"""Saga step: publish a payment event to the outbox.

Writes an ``outbox`` row (status ``pending``) in the same transaction so the
event is only published if the preceding money movement committed. The outbox
poller later publishes it reliably.
"""

from __future__ import annotations

import json
import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

NAME = "publish_event"


class NotifyStep:
    name = NAME

    async def run(self, ctx: dict, db: AsyncSession) -> None:
        if ctx.get("notified"):
            return  # idempotent
        payload = json.dumps({
            "transaction_id": ctx["transaction_id"],
            "amount": ctx["amount"],
            "currency": ctx["currency"],
            "source": ctx["source_account_id"],
            "destination": ctx["destination_account_id"],
        })
        await db.execute(
            text("INSERT INTO outbox (id, aggregate_id, event_type, payload, status) "
                 "VALUES (:id, :agg, 'payment.completed', :payload, 'pending')"),
            {"id": uuid.uuid4().hex, "agg": ctx["transaction_id"], "payload": payload},
        )
        await db.commit()
        ctx["notified"] = True

    async def compensate(self, ctx: dict, db: AsyncSession) -> None:
        # Outbox rows are derived events; no reverse needed (they were never published).
        return
