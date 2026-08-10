"""Compensation logic shared by saga steps.

Each money-moving step can be reversed idempotently: a debit is reversed by
crediting the same account, a credit by debiting it. Compensation functions only
act when the forward step actually executed (tracked in ``ctx``), so they are
safe to re-run.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def reverse_debit(ctx: dict, db: AsyncSession) -> None:
    """Reverse a prior debit by crediting the source account back."""
    if not ctx.get("debited"):
        return
    await db.execute(
        text("UPDATE accounts SET balance = balance + :amount, version = version + 1 "
             "WHERE id = :aid"),
        {"amount": ctx["amount"], "aid": ctx["source_account_id"]},
    )
    await db.execute(
        text("INSERT INTO ledger (id, transaction_id, account_id, entry_type, amount, "
             "balance_after) VALUES (:id, :txn, :aid, 'credit', :amt, "
             "(SELECT balance FROM accounts WHERE id = :aid))"),
        {"id": uuid.uuid4().hex, "txn": ctx["transaction_id"],
         "aid": ctx["source_account_id"], "amt": ctx["amount"]},
    )
    await db.commit()
    ctx["debited"] = False


async def reverse_credit(ctx: dict, db: AsyncSession) -> None:
    """Reverse a prior credit by debiting the destination account back."""
    if not ctx.get("credited"):
        return
    await db.execute(
        text("UPDATE accounts SET balance = balance - :amount, version = version + 1 "
             "WHERE id = :aid"),
        {"amount": ctx["amount"], "aid": ctx["destination_account_id"]},
    )
    await db.execute(
        text("INSERT INTO ledger (id, transaction_id, account_id, entry_type, amount, "
             "balance_after) VALUES (:id, :txn, :aid, 'debit', :amt, "
             "(SELECT balance FROM accounts WHERE id = :aid))"),
        {"id": uuid.uuid4().hex, "txn": ctx["transaction_id"],
         "aid": ctx["destination_account_id"], "amt": ctx["amount"]},
    )
    await db.commit()
    ctx["credited"] = False
