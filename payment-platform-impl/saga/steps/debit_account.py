"""Saga step: reserve funds by atomically debiting the source account.

Uses the hard backstop:
    UPDATE accounts SET balance = balance - :amount, version = version + 1
     WHERE id = :aid AND balance >= :amount

Rows updated == 0 means insufficient funds or account missing -> raise.
Idempotent: if ``ctx['debited']`` is already set, this is a no-op.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from saga.steps.compensate import reverse_debit
from shared.exceptions import InsufficientFundsError

NAME = "reserve_funds"


class DebitAccountStep:
    name = NAME

    async def run(self, ctx: dict, db: AsyncSession) -> None:
        if ctx.get("debited"):
            return  # idempotent: already executed
        result = await db.execute(
            text("UPDATE accounts SET balance = balance - :amount, version = version + 1 "
                 "WHERE id = :aid AND balance >= :amount"),
            {"amount": ctx["amount"], "aid": ctx["source_account_id"]},
        )
        if result.rowcount == 0:
            raise InsufficientFundsError("insufficient funds or account unavailable")
        await db.execute(
            text("INSERT INTO ledger (id, transaction_id, account_id, entry_type, amount, "
                 "balance_after) VALUES (:id, :txn, :aid, 'debit', :amt, "
                 "(SELECT balance FROM accounts WHERE id = :aid))"),
            {"id": uuid.uuid4().hex, "txn": ctx["transaction_id"],
             "aid": ctx["source_account_id"], "amt": ctx["amount"]},
        )
        await db.commit()
        ctx["debited"] = True

    async def compensate(self, ctx: dict, db: AsyncSession) -> None:
        await reverse_debit(ctx, db)
