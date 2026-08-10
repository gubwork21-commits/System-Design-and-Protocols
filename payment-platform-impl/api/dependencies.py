"""FastAPI dependency injection: database sessions and the Redis-backed scheduler."""

from __future__ import annotations

from typing import Optional

from fastapi import Request

from db.connection import get_session  # noqa: F401  (re-exported for routers)
from worker.scheduler import MemoryBackend, RedisBackend


def get_redis(request: Request):
    """Return the Redis client attached to the app state (None in tests if unset)."""
    return getattr(request.app.state, "redis", None)


def get_scheduler(request: Request):
    """Return a priority scheduler backed by the app's Redis client."""
    redis = get_redis(request)
    if redis is None:
        return MemoryBackend()
    return RedisBackend(redis)


def get_rate_limits(request: Request) -> dict:
    """Return per-tenant rate limits (defaults come from settings)."""
    return getattr(request.app.state, "rate_limits", None) or {}
