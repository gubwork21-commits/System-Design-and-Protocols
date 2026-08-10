"""Dead-letter queue handler.

When a job exceeds ``MAX_RETRY_ATTEMPTS`` it is moved here with full metadata so
operators can inspect and replay failures. Provides a memory backend for tests and
a Redis backend for production.
"""

from __future__ import annotations

import json
import time
import uuid
from typing import List, Optional

from shared.logging import emit, get_logger

logger = get_logger("worker.dead_letter")

REDIS_DL_KEY = "impl:dead-letter"


class DeadLetterStore:
    async def add(self, job_id: str, idempotency_key: Optional[str],
                  error: str, attempt_count: int, payload: dict) -> None: ...
    async def items(self) -> List[dict]: ...


class MemoryDeadLetterStore(DeadLetterStore):
    def __init__(self) -> None:
        self._items: List[dict] = []

    async def add(self, job_id: str, idempotency_key: Optional[str],
                  error: str, attempt_count: int, payload: dict) -> None:
        self._items.append({
            "id": uuid.uuid4().hex,
            "job_id": job_id,
            "idempotency_key": idempotency_key,
            "error_message": error,
            "attempt_count": attempt_count,
            "final_timestamp": time.time(),
            "original_payload": payload,
        })

    async def items(self) -> List[dict]:
        return list(self._items)


class RedisDeadLetterStore(DeadLetterStore):
    def __init__(self, redis_client) -> None:
        self.r = redis_client

    @classmethod
    def _key(cls, dl_id: str) -> str:
        return f"{REDIS_DL_KEY}:{dl_id}"

    async def add(self, job_id: str, idempotency_key: Optional[str],
                  error: str, attempt_count: int, payload: dict) -> None:
        dl_id = uuid.uuid4().hex
        entry = {
            "id": dl_id,
            "job_id": job_id,
            "idempotency_key": idempotency_key,
            "error_message": error,
            "attempt_count": attempt_count,
            "final_timestamp": time.time(),
            "original_payload": payload,
        }
        await self.r.set(self._key(dl_id), json.dumps(entry))
        await self.r.lpush(REDIS_DL_KEY, dl_id)

    async def items(self) -> List[dict]:
        ids = await self.r.lrange(REDIS_DL_KEY, 0, -1)
        out: List[dict] = []
        for dl_id in ids:
            raw = await self.r.get(self._key(dl_id))
            if raw:
                out.append(json.loads(raw))
        return out


def log_dead_letter(job_id: str, error: str, attempt_count: int) -> None:
    emit(logger, "job_dead_lettered", level="error",
         job_id=job_id, error=error, attempt_count=attempt_count)
