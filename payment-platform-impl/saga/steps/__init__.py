"""Saga steps for the payment workflow.

Each step exposes ``run(ctx, db)`` and ``compensate(ctx, db)``. The orchestrator
runs them in order and, on failure, executes compensations in reverse.
"""

from saga.steps.credit_account import CreditAccountStep
from saga.steps.debit_account import DebitAccountStep
from saga.steps.notify import NotifyStep

PAYMENT_STEPS = [
    DebitAccountStep(),
    CreditAccountStep(),
    NotifyStep(),
]

__all__ = ["PAYMENT_STEPS", "DebitAccountStep", "CreditAccountStep", "NotifyStep"]
