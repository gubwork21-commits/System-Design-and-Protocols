"""QoS priority scheduler.

Implements the same interface as
``payment-platform-arch/services/worker/priority_scheduler.py`` but adapted for the
async implementation layer.

* ``RedisBackend``  — production. Redis Sorted Sets (``ZADD``/``ZPOPMIN``) with an
  idempotency guard set; ``enqueue`` rejects a duplicate ``idempotency_key``.
* ``MemoryBackend`` — thread-safe, zero-dependency fallback for tests and local dev.

Score model (lower score == higher priority):

    score = class_offset - (now - enqueued_at) * aging_rate
            - max(0, deadline_ts - now) * deadline_weight
"""

from __future__ import annotations

import heapq
import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

PRIORITIES = ("P0", "P1", "P2", "P3")


@dataclass
class PriorityConfig:
    """Tunable weights for the priority score."""

    class_offsets: Dict[str, float] = field(
        default_factory=lambda: {"P0": 0, "P1": 1000, "P2": 2000, "P3": 3000}
    )
    aging_rate: float = 0.1        # score reduction per second elapsed
    deadline_weight: float = 10.0  # score reduction per second before deadline

    def offset(self, cls_: str) -> float:
        return self.class_offsets[cls_]


@dataclass
class Task:
    """A unit of scheduled work."""

    job_id: str
    priority: int                  # 0..3
    idempotency_key: Optional[str]
    payload: dict
    enqueued_at: float
    deadline_ts: Optional[float] = None
    attempts: int = 0

    @property
    def cls(self) -> str:
        return PRIORITIES[self.priority]

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "priority": self.priority,
            "idempotency_key": self.idempotency_key,
            "payload": self.payload,
            "enqueued_at": self.enqueued_at,
            "deadline_ts": self.deadline_ts,
            "attempts": self.attempts,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Task":
        return cls(
            job_id=d["job_id"],
            priority=int(d["priority"]),
            idempotency_key=d.get("idempotency_key"),
            payload=d.get("payload", {}),
            enqueued_at=float(d.get("enqueued_at", time.time())),
            deadline_ts=d.get("deadline_ts"),
            attempts=int(d.get("attempts", 0)),
        )


def compute_score(cls_: str, enqueued_at: float, now: Optional[float] = None,
                  deadline_ts: Optional[float] = None,
                  config: Optional[PriorityConfig] = None) -> float:
    cfg = config or PriorityConfig()
    if now is None:
        now = time.time()
    score = cfg.offset(cls_)
    score -= (now - enqueued_at) * cfg.aging_rate
    if deadline_ts is not None:
        score -= max(0.0, deadline_ts - now) * cfg.deadline_weight
    return score


class BaseBackend:
    async def enqueue(self, task: Task) -> bool: ...
    async def dequeue(self) -> Optional[Task]: ...
    async def rescore(self, task: Task) -> None: ...
    async def length(self, cls_: str) -> int: ...
    async def is_pending(self, idempotency_key: str) -> bool: ...
    async def clear(self) -> None: ...


class MemoryBackend(BaseBackend):
    """Thread-safe in-memory backend mirroring Redis ZSET ordering."""

    def __init__(self, config: Optional[PriorityConfig] = None) -> None:
        self._config = config or PriorityConfig()
        self._lock = threading.RLock()
        self._heap: List[Tuple[float, int, Task]] = []
        self._seq = 0
        self._alive: Dict[str, int] = {}
        self._counts: Dict[str, int] = {c: 0 for c in PRIORITIES}
        self._idem: Dict[str, str] = {}

    def _push(self, task: Task) -> None:
        self._seq += 1
        score = compute_score(task.cls, task.enqueued_at, time.time(),
                              task.deadline_ts, self._config)
        heapq.heappush(self._heap, (score, self._seq, task))
        self._alive[task.job_id] = self._seq
        self._counts[task.cls] += 1

    async def enqueue(self, task: Task) -> bool:
        with self._lock:
            if task.idempotency_key is not None:
                if task.idempotency_key in self._idem:
                    return False
                self._idem[task.idempotency_key] = task.job_id
            self._push(task)
            return True

    async def rescore(self, task: Task) -> None:
        with self._lock:
            self._counts[task.cls] = max(0, self._counts[task.cls] - 1)
            self._push(task)

    async def dequeue(self) -> Optional[Task]:
        with self._lock:
            now = time.time()
            while self._heap:
                score, seq, task = heapq.heappop(self._heap)
                if self._alive.get(task.job_id) != seq:
                    continue
                current = compute_score(task.cls, task.enqueued_at, now,
                                        task.deadline_ts, self._config)
                if abs(current - score) > 1e-9:
                    heapq.heappush(self._heap, (current, seq, task))
                    continue
                del self._alive[task.job_id]
                if task.idempotency_key is not None:
                    self._idem.pop(task.idempotency_key, None)
                self._counts[task.cls] = max(0, self._counts[task.cls] - 1)
                return task
            return None

    async def length(self, cls_: str) -> int:
        with self._lock:
            return self._counts[cls_]

    async def is_pending(self, idempotency_key: str) -> bool:
        with self._lock:
            return idempotency_key in self._idem

    async def clear(self) -> None:
        with self._lock:
            self._heap.clear()
            self._alive.clear()
            self._idem.clear()
            self._counts = {c: 0 for c in PRIORITIES}


class RedisBackend(BaseBackend):
    """Production backend on Redis Sorted Sets (async redis client)."""

    QUEUE_PREFIX = "impl:q:"
    IDEM_PREFIX = "impl:idem:"

    def __init__(self, redis_client, config: Optional[PriorityConfig] = None) -> None:
        self.r = redis_client
        self._config = config or PriorityConfig()

    @classmethod
    def _key(cls, cls_: str) -> str:
        return f"{cls.QUEUE_PREFIX}{cls_}"

    @classmethod
    def _idem_key(cls, ik: str) -> str:
        return f"{cls.IDEM_PREFIX}{ik}"

    async def enqueue(self, task: Task) -> bool:
        if task.idempotency_key is not None:
            added = await self.r.set(self._idem_key(task.idempotency_key), task.job_id,
                                     nx=True, ex=3600)
            if not added:
                return False
        score = compute_score(task.cls, task.enqueued_at, time.time(),
                              task.deadline_ts, self._config)
        await self.r.zadd(self._key(task.cls), {json.dumps(task.to_dict()): score})
        return True

    async def rescore(self, task: Task) -> None:
        score = compute_score(task.cls, task.enqueued_at, time.time(),
                              task.deadline_ts, self._config)
        await self.r.zadd(self._key(task.cls), {json.dumps(task.to_dict()): score})

    async def dequeue(self) -> Optional[Task]:
        for cls_ in PRIORITIES:
            item = await self.r.zpopmin(self._key(cls_))
            if item:
                task = Task.from_dict(json.loads(item[0][0]))
                if task.idempotency_key is not None:
                    await self.r.delete(self._idem_key(task.idempotency_key))
                return task
        return None

    async def length(self, cls_: str) -> int:
        return await self.r.zcard(self._key(cls_))

    async def is_pending(self, idempotency_key: str) -> bool:
        return bool(await self.r.exists(self._idem_key(idempotency_key)))

    async def clear(self) -> None:
        for cls_ in PRIORITIES:
            await self.r.delete(self._key(cls_))


def create_task(priority: int, idempotency_key: Optional[str], payload: dict,
                deadline_ts: Optional[float] = None) -> Task:
    return Task(
        job_id=uuid.uuid4().hex,
        priority=priority,
        idempotency_key=idempotency_key,
        payload=payload,
        enqueued_at=time.time(),
        deadline_ts=deadline_ts,
    )
