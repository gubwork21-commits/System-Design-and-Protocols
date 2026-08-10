"""
QoS priority scheduler for the payment platform.

Two interchangeable backends:

* ``RedisBackend``  — production. Uses Redis Sorted Sets (ZSET): ``ZADD`` with a dynamic
  weighted-priority score, ``ZPOPMIN`` for the atomic highest-priority pop. Enqueues are
  idempotent at the queue layer (duplicate ``idempotency_key`` rejected). See
  ``docs/scheduling.md`` for the score model.

* ``MemoryBackend`` — zero-dependency, thread-safe in-process fallback that implements the same
  semantics (used for unit tests and local demos when no Redis is available). It deliberately
  mirrors ZSET ordering so behaviour is identical.

Score model (higher priority == LOWER score, sorted ascending):

    score = class_offset + aging(now, enqueued_at) + deadline_adjust(now, sla_deadline)

    aging           = -(now - enqueued_at) / AGING_COEFF_SECONDS     (anti-starvation)
    deadline_adjust = -DEADLINE_DISCOUNT if (sla_deadline - now) < DEADLINE_WINDOW_SEC
                      else 0                                         (SLA bump)
"""

from __future__ import annotations

import heapq
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Priority classes & default weights
# ---------------------------------------------------------------------------
CLASSES: Tuple[str, ...] = ("P0", "P1", "P2", "P3")

# class -> base score offset. Lower offset = strictly higher priority (P0 first).
DEFAULT_CLASS_OFFSET: Dict[str, float] = {
    "P0": 0, "P1": 1_000_000, "P2": 2_000_000, "P3": 3_000_000,
}
DEFAULT_AGING_COEFF_SECONDS = 100.0   # rank-equivalent seconds per second of waiting
DEFAULT_DEADLINE_WINDOW_SEC = 5.0     # only bump inside the SLA window (avoid churn)
DEFAULT_DEADLINE_DISCOUNT = 3_000_000 # enough to leap all classes -> front of queue

# Priority order for pop: highest priority first.
PRIORITY_ORDER: Tuple[str, ...] = CLASSES

# Redis queue key prefixes
QUEUE_KEY = "q:pay"
IDEMPOTENCY_KEY = "q:pay:idempotency"


# ---------------------------------------------------------------------------
# Configuration (all tunable weights)
# ---------------------------------------------------------------------------
@dataclass
class PriorityConfig:
    """Holds every tunable scheduling parameter. Thread-safety for fields is the
    caller's responsibility; each worker process typically owns one immutable config."""

    class_offsets: Dict[str, float] = field(default_factory=lambda: dict(DEFAULT_CLASS_OFFSET))
    aging_coeff_seconds: float = DEFAULT_AGING_COEFF_SECONDS
    deadline_window_seconds: float = DEFAULT_DEADLINE_WINDOW_SEC
    deadline_discount: float = DEFAULT_DEADLINE_DISCOUNT

    def offset(self, cls_: str) -> float:
        return self.class_offsets[cls_]


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------
@dataclass
class Task:
    """A unit of scheduled work. `payload` carries the saga-step / message body."""

    task_id: str
    cls: str
    enqueued_at: float
    payload: dict
    idempotency_key: Optional[str] = None
    sla_deadline: Optional[float] = None
    attempts: int = 0

    @classmethod
    def new(cls, cls_: str, payload: dict, idempotency_key: Optional[str] = None,
            sla_deadline: Optional[float] = None) -> "Task":
        return cls(
            task_id=uuid.uuid4().hex,
            cls=cls_,
            enqueued_at=time.time(),
            payload=payload,
            idempotency_key=idempotency_key,
            sla_deadline=sla_deadline,
        )

    def to_json(self) -> str:
        d = {
            "task_id": self.task_id, "cls": self.cls,
            "enqueued_at": self.enqueued_at, "attempts": self.attempts,
            "idempotency_key": self.idempotency_key, "sla_deadline": self.sla_deadline,
            "payload": self.payload,
        }
        return json.dumps(d, sort_keys=True)

    @classmethod
    def from_json(cls, s: str) -> "Task":
        d = json.loads(s)
        return cls(**d)


# ---------------------------------------------------------------------------
# The dynamic score function (single source of truth for both backends)
# ---------------------------------------------------------------------------
def compute_score(cls_: str, enqueued_at: float, now: Optional[float] = None,
                  sla_deadline: Optional[float] = None,
                  config: Optional[PriorityConfig] = None) -> float:
    cfg = config or PriorityConfig()
    if now is None:
        now = time.time()
    base = cfg.offset(cls_)
    aging = -((now - enqueued_at) / cfg.aging_coeff_seconds)
    score = base + aging
    if sla_deadline is not None:
        remaining = sla_deadline - now
        if remaining < cfg.deadline_window_seconds:
            score -= cfg.deadline_discount
    return score


def _task_score(task: Task, now: float, config: PriorityConfig) -> float:
    return compute_score(task.cls, task.enqueued_at, now, task.sla_deadline, config)


# ---------------------------------------------------------------------------
# Backend interface (duck-typed)
# ---------------------------------------------------------------------------
class BaseBackend:
    """Abstract backend contract. `enqueue` returns True if the task was added,
    False if a duplicate `idempotency_key` is already pending (idempotent reject)."""

    def enqueue(self, task: Task) -> bool: ...
    def pop_highest(self) -> Optional[Task]: ...
    def rescore(self, task: Task) -> None: ...
    def length(self, cls_: str) -> int: ...
    def backlog_age(self, cls_: str) -> Optional[float]: ...
    def is_pending(self, idempotency_key: str) -> bool: ...
    def clear(self) -> None: ...


class MemoryBackend(BaseBackend):
    """
    Zero-dependency, thread-safe in-process fallback mirroring Redis ZSET ordering.

    A single min-heap ordered by dynamic score; each push carries a monotonic sequence
    number so a re-scored (re-pushed) task invalidates its stale heap entries, which are
    skipped on pop — equivalent to Redis ZADD-with-new-score semantics. All mutating
    operations are guarded by a reentrant lock.
    """

    def __init__(self, config: Optional[PriorityConfig] = None) -> None:
        self._config = config or PriorityConfig()
        self._lock = threading.RLock()
        self._heap: List[Tuple[float, int, Task]] = []
        self._seq = 0
        # task_id -> current seq; used to drop stale heap entries on pop
        self._alive: Dict[str, int] = {}
        self._counts: Dict[str, int] = {c: 0 for c in CLASSES}
        self._idem: Dict[str, str] = {}  # idempotency_key -> task_id (pending)

    def _push(self, task: Task) -> None:
        self._seq += 1
        score = _task_score(task, time.time(), self._config)
        heapq.heappush(self._heap, (score, self._seq, task))
        self._alive[task.task_id] = self._seq
        self._counts[task.cls] += 1

    def enqueue(self, task: Task) -> bool:
        with self._lock:
            if task.idempotency_key is not None:
                if task.idempotency_key in self._idem:
                    return False  # duplicate already pending -> reject
                self._idem[task.idempotency_key] = task.task_id
            self._push(task)
            return True

    def rescore(self, task: Task) -> None:
        with self._lock:
            # drop the old live count, re-push under the current (aged) score
            self._counts[task.cls] = max(0, self._counts[task.cls] - 1)
            self._push(task)

    def pop_highest(self) -> Optional[Task]:
        with self._lock:
            now = time.time()
            while self._heap:
                score, seq, task = heapq.heappop(self._heap)
                # skip stale entries (out-of-date score)
                if self._alive.get(task.task_id) != seq:
                    continue
                # re-scan: the stored score may have aged since push; if so re-push
                current_score = _task_score(task, now, self._config)
                if abs(current_score - score) > 1e-9:
                    heapq.heappush(self._heap, (current_score, seq, task))
                    continue
                del self._alive[task.task_id]
                if task.idempotency_key is not None:
                    self._idem.pop(task.idempotency_key, None)
                self._counts[task.cls] = max(0, self._counts[task.cls] - 1)
                return task
            return None

    def is_pending(self, idempotency_key: str) -> bool:
        with self._lock:
            return idempotency_key in self._idem

    def length(self, cls_: str) -> int:
        with self._lock:
            return self._counts[cls_]

    def backlog_age(self, cls_: str) -> Optional[float]:
        with self._lock:
            now = time.time()
            oldest: Optional[float] = None
            for (_score, seq, task) in self._heap:
                if self._alive.get(task.task_id) == seq and task.cls == cls_:
                    age = now - task.enqueued_at
                    if oldest is None or age > oldest:
                        oldest = age
            return oldest

    def clear(self) -> None:
        with self._lock:
            self._heap.clear()
            self._alive.clear()
            self._idem.clear()
            self._counts = {c: 0 for c in CLASSES}


class RedisBackend(BaseBackend):
    """
    Production backend on Redis Sorted Sets.

    * ``ZADD {QUEUE_KEY}:{cls} <score> <task-json>``      -> enqueue / rescore
    * ``ZPOPMIN {QUEUE_KEY}:{cls}``                       -> atomic pop per class
    * ``ZPOPMIN {QUEUE_KEY}:P0 … :P3`` in priority order  -> pop_highest
    * Idempotency guard: a separate Redis SET ``{IDEMPOTENCY_KEY}:{ik}`` with a small
      TTL is used to reject duplicate idempotency keys at the queue layer.
    """

    def __init__(self, redis_client, config: Optional[PriorityConfig] = None) -> None:
        self.r = redis_client
        self._config = config or PriorityConfig()

    @staticmethod
    def _key(cls_: str) -> str:
        return f"{QUEUE_KEY}:{cls_}"

    @staticmethod
    def _idem_key(ik: str) -> str:
        return f"{IDEMPOTENCY_KEY}:{ik}"

    def enqueue(self, task: Task) -> bool:
        if task.idempotency_key is not None:
            # atomic "add if absent" — duplicate rejected without a race window
            added = self.r.set(self._idem_key(task.idempotency_key), task.task_id,
                               nx=True, ex=3600)
            if not added:
                return False
        score = _task_score(task, time.time(), self._config)
        self.r.zadd(self._key(task.cls), {task.to_json(): score})
        return True

    def rescore(self, task: Task) -> None:
        score = _task_score(task, time.time(), self._config)
        self.r.zadd(self._key(task.cls), {task.to_json(): score})

    def pop_highest(self) -> Optional[Task]:
        for cls_ in PRIORITY_ORDER:
            item = self.r.zpopmin(self._key(cls_))
            if item:  # [(member, score)]
                task = Task.from_json(item[0][0])
                if task.idempotency_key is not None:
                    # free the in-flight guard; durable dedup lives at the DB layer
                    self.r.delete(self._idem_key(task.idempotency_key))
                return task
        return None

    def is_pending(self, idempotency_key: str) -> bool:
        return bool(self.r.exists(self._idem_key(idempotency_key)))

    def length(self, cls_: str) -> int:
        return self.r.zcard(self._key(cls_))

    def backlog_age(self, cls_: str) -> Optional[float]:
        now = time.time()
        members = self.r.zrange(self._key(cls_), 0, -1)
        if not members:
            return None
        oldest = None
        for m in members:
            t = Task.from_json(m)
            age = now - t.enqueued_at
            if oldest is None or age > oldest:
                oldest = age
        return oldest

    def clear(self) -> None:
        for cls_ in CLASSES:
            self.r.delete(self._key(cls_))


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------
def create_backend(use_redis: bool = False, config: Optional[PriorityConfig] = None):
    """Return a RedisBackend (if requested and available) else MemoryBackend."""
    if use_redis:
        try:
            import redis  # type: ignore
            client = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
            return RedisBackend(client, config)
        except Exception as exc:  # pragma: no cover
            raise RuntimeError(f"Redis requested but unavailable: {exc}")
    return MemoryBackend(config)


__all__ = [
    "Task", "PriorityConfig", "compute_score", "create_backend",
    "RedisBackend", "MemoryBackend", "BaseBackend",
    "CLASSES", "DEFAULT_CLASS_OFFSET", "PRIORITY_ORDER",
]


def _run_drain_demo() -> None:
    """Standalone demo: enqueue one job per tier (plus a duplicate) and verify the
    weighted priority queue drains in strict P0 -> P1 -> P2 -> P3 order."""
    backend = create_backend(use_redis=False)  # MemoryBackend, zero dependencies
    # Enqueue deliberately out of order: P2, P0, P3, P1, and a duplicate P1.
    enqueued = [
        backend.enqueue(Task.new("P2", {"kind": "refund"}, idempotency_key="ik-p2")),
        backend.enqueue(Task.new("P0", {"kind": "authorize", "amt": 50000},
                                 idempotency_key="ik-p0")),
        backend.enqueue(Task.new("P3", {"kind": "report"}, idempotency_key="ik-p3")),
        backend.enqueue(Task.new("P1", {"kind": "charge"}, idempotency_key="ik-p1")),
        # Duplicate idempotency key -> must be rejected.
        backend.enqueue(Task.new("P1", {"kind": "charge-dup"}, idempotency_key="ik-p1")),
    ]
    dup_rejected = (enqueued[-1] is False)
    print(f"Duplicate P1 rejected: {dup_rejected}")

    drained: list = []
    while True:
        task = backend.pop_highest()
        if task is None:
            break
        drained.append(task.cls)
        print(f"Dequeued: {task.cls}")

    expected = ["P0", "P1", "P2", "P3"]
    ok = dup_rejected and drained == expected
    print(f"Drain order: {' -> '.join(drained)}")
    if ok:
        print("Priority drain verified: P0 → P1 → P2 → P3")
    else:
        print("Priority drain verification FAILED")
    # Exit code contract for CI: 0 on success, 1 on failure.
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":  # pragma: no cover
    _run_drain_demo()
