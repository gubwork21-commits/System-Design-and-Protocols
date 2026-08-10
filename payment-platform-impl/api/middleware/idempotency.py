"""Idempotency enforcement middleware.

On ``POST /payments`` an ``Idempotency-Key`` header is required. If the key was
seen before, the previously-computed response is returned from cache (24h TTL)
without re-executing. The durable deduplication guarantee additionally lives in
the ``transactions.idempotency_key`` UNIQUE constraint.

State (Redis client) is reached through an injected ``get_state`` callable so the
middleware works regardless of Starlette's internal middleware-chain ordering.
"""

from __future__ import annotations

import base64
import json

CACHE_TTL_SECONDS = 60 * 60 * 24  # 24h


class IdempotencyMiddleware:
    def __init__(self, app, get_state=None) -> None:
        self.app = app
        self._get_state = get_state or (lambda: self.app.state)

    def _state(self):
        return self._get_state()

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or scope["method"] != "POST" \
                or not scope["path"].startswith("/payments"):
            await self.app(scope, receive, send)
            return

        headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
        key = headers.get("idempotency-key")
        if not key:
            await self._send_json(scope, send, 400, {"detail": "missing Idempotency-Key"})
            return

        redis = getattr(self._state(), "redis", None)
        cache_key = f"idem:{key}"

        if redis is not None:
            cached = await redis.get(cache_key)
            if cached:
                payload = json.loads(cached)
                await self._send_raw(scope, send, int(payload["status"]),
                                     base64.b64decode(payload["body"]))
                return

        captured: dict = {"status": 200, "chunks": []}

        async def send_wrapper(message) -> None:
            if message["type"] == "http.response.start":
                captured["status"] = message["status"]
            elif message["type"] == "http.response.body":
                captured["chunks"].append(message.get("body", b""))
            await send(message)

        await self.app(scope, receive, send_wrapper)

        if redis is not None and captured["status"] in (200, 201, 202):
            body = b"".join(captured["chunks"])
            payload = json.dumps({
                "status": captured["status"],
                "body": base64.b64encode(body).decode(),
            })
            await redis.set(cache_key, payload, ex=CACHE_TTL_SECONDS)

    async def _send_json(self, scope, send, status: int, body: dict) -> None:
        await self._send_raw(scope, send, status, json.dumps(body).encode())

    async def _send_raw(self, scope, send, status: int, body: bytes) -> None:
        await send({
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ],
        })
        await send({"type": "http.response.body", "body": body})
