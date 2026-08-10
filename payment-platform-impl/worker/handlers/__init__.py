"""Payment handlers dispatched by the worker consumer based on job type."""

from worker.handlers.authorize import AuthorizeHandler
from worker.handlers.batch import BatchHandler
from worker.handlers.process_payment import ProcessPaymentHandler
from worker.handlers.refund import RefundHandler

HANDLER_REGISTRY = {
    "authorize": AuthorizeHandler(),
    "process_payment": ProcessPaymentHandler(),
    "refund": RefundHandler(),
    "batch": BatchHandler(),
}

__all__ = ["HANDLER_REGISTRY", "AuthorizeHandler", "ProcessPaymentHandler",
           "RefundHandler", "BatchHandler"]
