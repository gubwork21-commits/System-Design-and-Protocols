"""QoS worker consume loop.

Pops jobs in strict P0 -> P1 -> P2 -> P3 order, acquires a distributed lock for
the (user, transaction) pair, checks the seen-keys store, dispatches to the
matching handler, and on failure retries with exponential backoff (max attempts
bounded) before dead-lettering. Graceful shutdown is supported via a stop event
checked between jobs (an in-flight job always completes).
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass
from typing import Dict, Optional

from shared.config import get_settings
from shared.exceptions import RetryableError
from shared.logging import emit, get_logger
from worker.dead_letter import DeadLetterStore, log_dead_letter
from worker.locking import BaseLockCoordinator, lock_key
from worker.scheduler import Task

logger = get_logger("worker.consumer")


@dataclass
class WorkerConfig:
    max_attempts: int = 3
    base_delay: float = 2.0
    max_delay: float = 30.0
    jitter: bool = True
    poll_interval: float = 0.01


class SeenStore:
    async def is_processed(self, idempotency_key: str) -> bool: ...
    async def mark_processed(self, idempotency_key: str) -> None: ...


class MemorySeenStore(SeenStore):
    def __init__(self) -> None:
        self._seen: set = set()

    async def is_processed(self, idempotency_key: str) -> bool:
        return idempotency_key in self._seen

    async def mark_processed(self, idempotency_key: str) -> None:
        self._seen.add(idempotency_key)


class RedisSeenStore(SeenStore):
    PREFIX = "impl:seen:"

    def __init__(self, redis_client) -> None:
        self.r = redis_client

    @classmethod
    def _key(cls, ik: str) -> str:
        return f"{cls.PREFIX}{ik}"

    async def is_processed(self, idempotency_key: str) -> bool:
        return bool(await self.r.sismember(self._key(idempotency_key), "1"))

    async def mark_processed(self, idempotency_key: str) -> None:
        await self.r.sadd(self._key(idempotency_key), "1")


def backoff_delay(config: WorkerConfig, attempt: int) -> float:
    """Exponential backoff (2^attempt) with optional jitter, capped at max_delay."""
    delay = min(config.base_delay * (2 ** attempt), config.max_delay)
    if config.jitter:
        delay += random.uniform(0, 1.0)
    return delay


class Worker:
    def __init__(self, scheduler, locking: BaseLockCoordinator, handlers: dict,
                 db_get=None, dead_letter: Optional[DeadLetterStore] = None,
                 seen: Optional[SeenStore] = None, config: Optional[WorkerConfig] = None) -> None:
        self.scheduler = scheduler
        self.locking = locking
        self.handlers = handlers
        self.db_get = db_get
        self.dead_letter = dead_letter
        self.seen = seen
        self.config = config or WorkerConfig()
        self._settings = get_settings()

    async def run(self, stop_event: asyncio.Event, exit_when_empty: bool = False) -> None:
        emit(logger, "worker_started", max_attempts=self.config.max_attempts)
        while not stop_event.is_set():
            task = await self.scheduler.dequeue()
            if task is None:
                if exit_when_empty:
                    break
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.config.poll_interval)
                except asyncio.TimeoutError:
                    continue
                continue
            await self.process(task)
        emit(logger, "worker_stopped")

    async def process(self, task: Task) -> None:
        job = task.to_dict()
        job_type = job["payload"].get("type", "process_payment")
        handler = self.handlers.get(job_type)
        if handler is None:
            await self._dead_letter(job, f"no handler for type {job_type}")
            return

        ik = job.get("idempotency_key")
        if ik and self.seen is not None and await self.seen.is_processed(ik):
            emit(logger, "job_skipped_idempotent", job_id=job["job_id"])
            return

        user_id = job["payload"].get("user_id") or job["payload"].get("account_id") or "default"
        txn_ref = job["payload"].get("transaction_id") or job["job_id"]
        key = lock_key(str(user_id), str(txn_ref))
        owner = uuid.uuid4().hex
        ttl_ms = self._settings.LOCK_TTL_MS

        lease = await self.locking.acquire(key, owner, ttl_ms)
        if lease is None:
            await self._requeue(job, task, "lock_contention")
            return

        try:
            await self._dispatch(handler, job)
            if ik and self.seen is not None:
                await self.seen.mark_processed(ik)
            emit(logger, "job_acked", job_id=job["job_id"], type=job_type)
        except RetryableError as exc:
            await self._on_failure(job, task, str(exc))
        except Exception as exc:  # noqa: BLE001
            await self._on_failure(job, task, f"{type(exc).__name__}: {exc}")
        finally:
            await self.locking.release(key, owner)

    async def _dispatch(self, handler, job) -> None:
        if self.db_get is not None:
            async with self.db_get()() as db:
                await handler.handle(job, db)
        else:
            await handler.handle(job, None)

    async def _on_failure(self, job: dict, task: Task, error: str) -> None:
        attempts = task.attempts + 1
        if attempts < self.config.max_attempts:
            delay = backoff_delay(self.config, attempts)
            emit(logger, "job_retry", job_id=job["job_id"], attempt=attempts,
                 delay=round(delay, 3))
            await asyncio.sleep(delay)
            await self._requeue(job, task, "retry", attempts=attempts)
        else:
            await self._dead_letter(job, error, attempts)

    async def _requeue(self, job: dict, task: Task, reason: str, attempts: Optional[int] = None) -> None:
        retry = Task(
            job_id=task.job_id,
            priority=task.priority,
            idempotency_key=task.idempotency_key,
            payload=job["payload"],
            enqueued_at=task.enqueued_at,
            deadline_ts=task.deadline_ts,
            attempts=attempts if attempts is not None else task.attempts + 1,
        )
        await self.scheduler.enqueue(retry)
        emit(logger, "job_requeued", job_id=job["job_id"], reason=reason)

    async def _dead_letter(self, job: dict, error: str, attempts: Optional[int] = None) -> None:
        if self.dead_letter is not None:
            await self.dead_letter.add(
                job_id=job["job_id"],
                idempotency_key=job.get("idempotency_key"),
                error=error,
                attempt_count=attempts if attempts is not None else job.get("attempts", 1),
                payload=job.get("payload", {}),
            )
        log_dead_letter(job["job_id"], error,
                        attempts if attempts is not None else job.get("attempts", 1))


def _run_worker() -> None:
    """Production entry point: run the worker until SIGTERM."""
    import asyncio
    import signal

    import redis.asyncio as aioredis

    from db.connection import get_sessionmaker
    from shared.config import get_settings
    from worker.dead_letter import RedisDeadLetterStore
    from worker.handlers import HANDLER_REGISTRY
    from worker.locking import RedisLockCoordinator
    from worker.scheduler import RedisBackend

    settings = get_settings()
    client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    worker = Worker(
        scheduler=RedisBackend(client),
        locking=RedisLockCoordinator(client),
        handlers=HANDLER_REGISTRY,
        db_get=get_sessionmaker,
        dead_letter=RedisDeadLetterStore(client),
        seen=RedisSeenStore(client),
        config=WorkerConfig(max_attempts=settings.MAX_RETRY_ATTEMPTS),
    )
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    loop.run_until_complete(worker.run(stop))


if __name__ == "__main__":  # pragma: no cover
    _run_worker()
