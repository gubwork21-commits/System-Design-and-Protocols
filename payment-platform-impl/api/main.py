"""FastAPI application entry point.

Creates the app, attaches the Redis client to ``app.state``, registers the
idempotency and rate-limit middleware, installs exception handlers for platform
errors, and includes the accounts, payments, and health routers.
"""

from __future__ import annotations

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from api.middleware.idempotency import IdempotencyMiddleware
from api.middleware.rate_limit import RateLimitMiddleware
from api.routers import accounts, health, payments
from shared.config import get_settings
from shared.exceptions import PaymentError

settings = get_settings()

app = FastAPI(
    title="Payment Platform API",
    description="High-volume payment platform (50k+ TPS) with QoS priority scheduling.",
    version="1.0.0",
)

app.state.redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)

app.add_middleware(IdempotencyMiddleware, get_state=lambda: app.state)
app.add_middleware(RateLimitMiddleware, get_state=lambda: app.state)

app.include_router(accounts.router)
app.include_router(payments.router)
app.include_router(health.router)


@app.exception_handler(PaymentError)
async def payment_error_handler(request: Request, exc: PaymentError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": str(exc), "code": exc.code})


@app.get("/metrics", include_in_schema=False)
async def metrics() -> str:
    """Minimal Prometheus-style text metrics for the API service."""
    return (
        "# HELP payment_api_up Whether the API is up.\n"
        "# TYPE payment_api_up gauge\n"
        "payment_api_up 1\n"
    )
