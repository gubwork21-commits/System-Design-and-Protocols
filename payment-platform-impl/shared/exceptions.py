"""Shared exception types used across the API, worker, saga, and outbox layers."""


class PaymentError(Exception):
    """Base class for all platform errors."""

    status_code: int = 400
    code: str = "payment_error"


class AccountNotFoundError(PaymentError):
    status_code = 404
    code = "account_not_found"


class AccountInactiveError(PaymentError):
    status_code = 422
    code = "account_inactive"


class InsufficientFundsError(PaymentError):
    status_code = 422
    code = "insufficient_funds"


class InvalidAmountError(PaymentError):
    status_code = 422
    code = "invalid_amount"


class CurrencyMismatchError(PaymentError):
    status_code = 422
    code = "currency_mismatch"


class MissingIdempotencyKeyError(PaymentError):
    status_code = 400
    code = "missing_idempotency_key"


class RateLimitExceededError(PaymentError):
    status_code = 429
    code = "rate_limit_exceeded"


class RetryableError(PaymentError):
    """A transient failure the worker should retry with backoff."""
    status_code = 502
    code = "retryable"


class NonRetryableError(PaymentError):
    """A permanent failure the worker should dead-letter immediately."""
    status_code = 422
    code = "non_retryable"


class SagaError(PaymentError):
    status_code = 500
    code = "saga_error"


class NotFoundError(PaymentError):
    status_code = 404
    code = "not_found"
