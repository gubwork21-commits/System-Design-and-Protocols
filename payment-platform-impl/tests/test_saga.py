"""Saga orchestrator tests: happy path, step2 failure, step3 failure + compensation,
and idempotent re-run."""

from __future__ import annotations

import pytest
from sqlalchemy import select

from db.connection import get_sessionmaker
from db.models import Account, Saga, Transaction
from saga.orchestrator import SagaOrchestrator
from shared.exceptions import InsufficientFundsError, NonRetryableError


async def _seed(db, owner, balance):
    acct = Account(owner_id=owner, currency="USD", balance=balance, status="active")
    db.add(acct)
    await db.commit()
    await db.refresh(acct)
    return acct


async def _make_txn(db, src_id, dst_id, amount):
    txn = Transaction(
        idempotency_key=f"ik-{src_id}-{dst_id}",
        account_id=src_id,
        destination_account_id=dst_id,
        amount=amount,
        currency="USD",
        direction="debit",
        status="queued",
        priority=1,
    )
    db.add(txn)
    await db.commit()
    await db.refresh(txn)
    return txn


def _ctx(src, dst, amount):
    return {
        "saga_type": "payment",
        "source_account_id": src,
        "destination_account_id": dst,
        "amount": amount,
        "currency": "USD",
        "transaction_id": "txn-placeholder",
    }


async def test_happy_path_all_steps_complete(db_engine):
    async with get_sessionmaker()() as db:
        src = await _seed(db, "h-owner1", 100.0)
        dst = await _seed(db, "h-owner2", 50.0)
        txn = await _make_txn(db, src.id, dst.id, 30.0)
        ctx = _ctx(src.id, dst.id, 30.0)
        ctx["transaction_id"] = txn.id

        result = await SagaOrchestrator().execute(ctx, db)

        await db.refresh(src)
        await db.refresh(dst)
        await db.refresh(txn)
        assert float(src.balance) == 70.0
        assert float(dst.balance) == 80.0
        assert txn.status == "completed"
        assert txn.saga_id
        saga = await db.get(Saga, txn.saga_id)
        assert saga.status == "completed"
        assert result["status"] == "completed"


async def test_step2_failure_insufficient_funds_no_side_effect(db_engine):
    async with get_sessionmaker()() as db:
        src = await _seed(db, "f-owner1", 10.0)
        dst = await _seed(db, "f-owner2", 50.0)
        txn = await _make_txn(db, src.id, dst.id, 100.0)
        ctx = _ctx(src.id, dst.id, 100.0)
        ctx["transaction_id"] = txn.id

        with pytest.raises(InsufficientFundsError):
            await SagaOrchestrator().execute(ctx, db)

        await db.refresh(src)
        await db.refresh(dst)
        await db.refresh(txn)
        assert float(src.balance) == 10.0   # unchanged
        assert float(dst.balance) == 50.0   # unchanged
        assert txn.status == "failed"


async def test_step3_failure_compensates_debit(db_engine):
    async with get_sessionmaker()() as db:
        src = await _seed(db, "c-owner1", 100.0)
        # destination does not exist -> credit step fails after debit succeeds
        txn = await _make_txn(db, src.id, "missing-dest", 40.0)
        ctx = _ctx(src.id, "missing-dest", 40.0)
        ctx["transaction_id"] = txn.id

        with pytest.raises(NonRetryableError):
            await SagaOrchestrator().execute(ctx, db)

        await db.refresh(src)
        await db.refresh(txn)
        assert float(src.balance) == 100.0   # debit was compensated
        assert txn.status == "failed"


async def test_re_run_completed_step_is_noop(db_engine):
    async with get_sessionmaker()() as db:
        src = await _seed(db, "r-owner1", 100.0)
        dst = await _seed(db, "r-owner2", 50.0)
        txn = await _make_txn(db, src.id, dst.id, 20.0)
        ctx = _ctx(src.id, dst.id, 20.0)
        ctx["transaction_id"] = txn.id

        orchestrator = SagaOrchestrator()
        first = await orchestrator.execute(ctx, db)
        second = await orchestrator.execute(ctx, db)

        assert first["status"] == "completed"
        assert second["idempotent"] is True
        await db.refresh(src)
        await db.refresh(dst)
        assert float(src.balance) == 80.0   # debited exactly once
        assert float(dst.balance) == 70.0   # credited exactly once
