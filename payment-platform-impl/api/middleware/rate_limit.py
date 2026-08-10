"""Per-tenant rate-limiting middleware.

Uses a fixed-window counter keyed on ``X-Tenant-ID`` (default: ``default``).
Standard tenants are limited to ``RATE_LIMIT_STANDARD`` req/min, premium tenants
to ``RATE_LIMIT_PREMIUM``. Over-limit requests get ``429`` with a ``Retry-After``
header. Limits can be overridden per-tenant via ``app.state.rate_limits``.
"""

from __future__ import annotations

import json
import time

from shared.config import get_settings


class RateLimitMiddleware:
    WINDOW_SECONDS = 60

    def __init__(self, app, get_state=None) -> None:
        self.app = app
        self._get_state = get_state or (lambda: self.app.state)
        self.settings = get_settings()

    def _state(self):
        return self._get_state()

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
        tenant = headers.get("x-tenant-id", "default")
        redis = getattr(self._state(), "redis", None)

        if redis is not None:
            limit = self._limit_for(tenant)
            window = int(time.time()) // self.WINDOW_SECONDS
            key = f"rate:{tenant}:{window}"
            count = await redis.incr(key)
            if count == 1:
                await redis.expire(key, self.WINDOW_SECONDS + 60)
            if count > limit:
                await self._send_429(scope, send)
                return

        await self.app(scope, receive, send)

    def _limit_for(self, tenant: str) -> int:
        overrides = getattr(self._state(), "rate_limits", None) or {}
        if tenant in overrides:
            return int(overrides[tenant])
        if tenant.startswith("premium") or tenant == "premium":
            return self.settings.RATE_LIMIT_PREMIUM
        return self.settings.RATE_LIMIT_STANDARD

    async def _send_429(self, scope, send) -> None:
        body = json.dumps({"detail": "rate limit exceeded"}).encode()
        await send({
            "type": "http.response.start",
            "status": 429,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"retry-after", b"60"),
            ],
        })
        await send({"type": "http.response.body", "body": body})
