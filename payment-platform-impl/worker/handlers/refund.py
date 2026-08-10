"""P2 handler: refund. Reverses a prior payment by crediting the source back.

For this implementation the refund runs a ``refund`` saga that simply credits the
source account and records a ledger entry plus outbox event.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.logging import emit, get_logger

logger = get_logger("worker.handler.refund")


class RefundHandler:
    type = "refund"

    async def handle(self, job: dict, db: AsyncSession) -> dict:
        payload = job["payload"]
        amount = float(payload["amount"])
        account_id = payload["account_id"]
        txn_id = payload.get("transaction_id", uuid.uuid4().hex)

        emit(logger, "refund_started", job_id=job["job_id"], transaction_id=txn_id)

        await db.execute(
            text("UPDATE accounts SET balance = balance + :amount, version = version + 1 "
                 "WHERE id = :aid"),
            {"amount": amount, "aid": account_id},
        )
        await db.execute(
            text("INSERT INTO ledger (id, transaction_id, account_id, entry_type, amount, "
                 "balance_after) VALUES (:id, :txn, :aid, 'credit', :amt, "
                 "(SELECT balance FROM accounts WHERE id = :aid))"),
            {"id": uuid.uuid4().hex, "txn": txn_id, "aid": account_id, "amt": amount},
        )
        await db.execute(
            text("INSERT INTO outbox (id, aggregate_id, event_type, payload, status) "
                 "VALUES (:id, :agg, 'refund.completed', :payload, 'pending')"),
            {"id": uuid.uuid4().hex, "agg": txn_id,
             "payload": '{"transaction_id":"%s","amount":%s}' % (txn_id, amount)},
        )
        await db.commit()

        emit(logger, "refund_completed", job_id=job["job_id"], transaction_id=txn_id)
        return {"status": "refunded"}
