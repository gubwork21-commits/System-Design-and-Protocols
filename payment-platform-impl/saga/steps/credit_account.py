"""Saga step: credit the destination account and record a ledger entry.

Idempotent: if ``ctx['credited']`` is already set, this is a no-op.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from saga.steps.compensate import reverse_credit
from shared.exceptions import NonRetryableError

NAME = "credit_destination"


class CreditAccountStep:
    name = NAME

    async def run(self, ctx: dict, db: AsyncSession) -> None:
        if ctx.get("credited"):
            return  # idempotent
        result = await db.execute(
            text("UPDATE accounts SET balance = balance + :amount, version = version + 1 "
                 "WHERE id = :aid"),
            {"amount": ctx["amount"], "aid": ctx["destination_account_id"]},
        )
        if result.rowcount == 0:
            raise NonRetryableError("destination account not found")
        await db.execute(
            text("INSERT INTO ledger (id, transaction_id, account_id, entry_type, amount, "
                 "balance_after) VALUES (:id, :txn, :aid, 'credit', :amt, "
                 "(SELECT balance FROM accounts WHERE id = :aid))"),
            {"id": uuid.uuid4().hex, "txn": ctx["transaction_id"],
             "aid": ctx["destination_account_id"], "amt": ctx["amount"]},
        )
        await db.commit()
        ctx["credited"] = True

    async def compensate(self, ctx: dict, db: AsyncSession) -> None:
        await reverse_credit(ctx, db)
