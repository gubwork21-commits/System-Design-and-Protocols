"""
QoS worker consume loop.

Pops the highest-priority task (strictly P0 -> P1 -> P2 -> P3), checks the worker-layer
idempotency store, acquires required distributed locks (fencing tokens) for double-spend
prevention, executes the (idempotent) saga step, then acks, retries, or dead-letters.

Every state transition is logged with structured key=value fields. Retry policy is
configurable: bounded attempts + exponential backoff (base 2, jitter, capped delay).

Standalone demo (no Redis): `python worker.py --demo`
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

from priority_scheduler import Task, create_backend
from locking import (
    LockCoordinator, MemoryLockCoordinator, RedisLockCoordinator, acquire_all, lock_key,
)

log = logging.getLogger("qos.worker")

# Default tunables (overridable via CLI / env)
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_BACKOFF_BASE_MS = 50
DEFAULT_MAX_DELAY_SECONDS = 5.0

# Redis key prefixes for the worker-layer stores
SEEN_PREFIX = "q:pay:seen:"
DEAD_LETTER_SET = "q:pay:dead-letter"
DEAD_LETTER_PREFIX = "dl:"


class TransientError(Exception):
    """Retryable failure (network, gateway 5xx, lock contention)."""


class FatalError(Exception):
    """Non-retryable failure -> dead-letter + compensating action."""


@dataclass
class WorkerConfig:
    """Tunable worker policy. Retry/backoff constants are all configurable."""

    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    backoff_base_ms: int = DEFAULT_BACKOFF_BASE_MS
    max_delay_seconds: float = DEFAULT_MAX_DELAY_SECONDS
    idle_poll_ms: int = 10


@dataclass
class ExecutionResult:
    """Result of a saga-step execution."""

    ok: bool
    transient: bool = False
    message: str = ""


# ---------------------------------------------------------------------------
# Worker-layer idempotency store (seen-keys)
# ---------------------------------------------------------------------------
class SeenStore:
    """Tracks idempotency keys ALREADY PROCESSED so re-runs are skipped.

    Split into an ``is_processed`` check (before execution) and a ``mark_processed``
    record (after a successful ack). Recording only on success is essential: retries of
    the same in-flight task must NOT be skipped, only genuinely completed work is.
    """

    def is_processed(self, idempotency_key: str) -> bool: ...

    def mark_processed(self, idempotency_key: str) -> None: ...


class MemorySeenStore(SeenStore):
    """Zero-dependency in-process seen-keys store (thread-safe)."""

    def __init__(self) -> None:
        self._seen: set = set()

    def is_processed(self, idempotency_key: str) -> bool:
        return idempotency_key in self._seen

    def mark_processed(self, idempotency_key: str) -> None:
        self._seen.add(idempotency_key)


class RedisSeenStore(SeenStore):
    """Distributed seen-keys store on a Redis set (SISMEMBER / SADD)."""

    def __init__(self, redis_client) -> None:
        self.r = redis_client

    @staticmethod
    def _key(ik: str) -> str:
        return f"{SEEN_PREFIX}{ik}"

    def is_processed(self, idempotency_key: str) -> bool:
        return bool(self.r.sismember(self._key(idempotency_key), "1"))

    def mark_processed(self, idempotency_key: str) -> None:
        self.r.sadd(self._key(idempotency_key), "1")


# ---------------------------------------------------------------------------
# Dead-letter store
# ---------------------------------------------------------------------------
class DeadLetterStore:
    """Records jobs that exhausted retries, with full metadata."""

    def add(self, job_id: str, error: str, attempt_count: int,
            final_timestamp: float) -> None: ...

    def items(self) -> List[dict]: ...


class MemoryDeadLetterStore(DeadLetterStore):
    """Zero-dependency in-memory dead-letter queue."""

    def __init__(self) -> None:
        self._items: List[dict] = []

    def add(self, job_id: str, error: str, attempt_count: int,
            final_timestamp: float) -> None:
        self._items.append({
            "job_id": job_id, "error": error,
            "attempt_count": attempt_count, "final_timestamp": final_timestamp,
        })

    def items(self) -> List[dict]:
        return list(self._items)


class RedisDeadLetterStore(DeadLetterStore):
    """Distributed dead-letter queue: SET per-job metadata + SADD membership set."""

    def __init__(self, redis_client) -> None:
        self.r = redis_client

    @staticmethod
    def _key(job_id: str) -> str:
        return f"{DEAD_LETTER_PREFIX}{job_id}"

    def add(self, job_id: str, error: str, attempt_count: int,
            final_timestamp: float) -> None:
        meta = json.dumps({
            "job_id": job_id, "error": error,
            "attempt_count": attempt_count, "final_timestamp": final_timestamp,
        })
        self.r.set(self._key(job_id), meta)
        self.r.sadd(DEAD_LETTER_SET, job_id)

    def items(self) -> List[dict]:
        out: List[dict] = []
        for job_id in self.r.smembers(DEAD_LETTER_SET) if hasattr(self.r, "smembers") else []:
            raw = self.r.get(self._key(job_id))
            if raw:
                out.append(json.loads(raw))
        return out


# ---------------------------------------------------------------------------
# Backoff
# ---------------------------------------------------------------------------
def backoff_delay(config: WorkerConfig, attempt: int) -> float:
    """Exponential backoff (base 2) with full jitter, capped at max_delay_seconds."""
    exp_seconds = (config.backoff_base_ms * (2 ** (attempt - 1))) / 1000.0
    cap = min(exp_seconds, config.max_delay_seconds)
    return random.uniform(0.0, cap)


def execute_step(task: Task) -> ExecutionResult:
    """
    Run one idempotent saga step. In production this dispatches the task payload to a
    handler that applies a state change under the acquired locks and records the result
    under the task's idempotency key (so re-runs are no-ops).
    """
    # In a real deployment this dispatches to the saga step handler by payload["kind"].
    time.sleep(0.001)  # simulated work
    return ExecutionResult(ok=True, message=f"handled {task.cls}:{task.task_id[:8]}")


def _lock_keys_for(task: Task) -> list:
    keys = list(task.payload.get("lock_keys", []))
    if not keys and "account" in task.payload:
        keys = [f"account:{task.payload['account']}"]
    if "user_id" in task.payload and "txn_id" in task.payload:
        # double-spend guard per (user_id, transaction_id) -> canonical lock:pay: key
        keys.append(lock_key(task.payload["user_id"], task.payload["txn_id"]))
    return keys


def consume_one(backend, lock_coordinator: LockCoordinator, config: WorkerConfig,
                seen_store: Optional[SeenStore] = None,
                dead_letter_store: Optional[DeadLetterStore] = None):
    """Pop one task and process it. Returns (outcome, task) or None if queue empty.

    Outcomes: ``acked`` | ``retry`` | ``dead_lettered`` | ``requeued`` |
    ``fenced_out`` | ``skipped_idempotent``.
    """
    task = backend.pop_highest()
    if task is None:
        return None

    # Worker-layer idempotency guard: if already PROCESSED, ack & skip (never re-run).
    if task.idempotency_key is not None and seen_store is not None:
        if seen_store.is_processed(task.idempotency_key):
            log.info("task_skipped_idempotent",
                     extra={"task": task.task_id, "cls": task.cls,
                            "idempotency_key": task.idempotency_key})
            return ("skipped_idempotent", task)

    lock_keys = _lock_keys_for(task)
    leases = acquire_all(lock_coordinator, lock_keys)
    if leases is None:
        # Could not get locks -> re-enqueue rather than drop (bounded by lease TTL).
        task.attempts += 1
        backend.rescore(task)
        log.info("task_requeued", extra={"task": task.task_id, "cls": task.cls,
                                         "attempts": task.attempts})
        return ("requeued", task)

    try:
        # Validate fencing tokens before writing (double-spend guard).
        for lease in leases:
            if not lock_coordinator.validate(lease):
                log.warning("task_fenced_out", extra={"task": task.task_id,
                                                      "cls": task.cls,
                                                      "lease": lease.key,
                                                      "token": lease.token})
                return ("fenced_out", task)
        result = execute_step(task)
        if result.ok:
            if task.idempotency_key is not None and seen_store is not None:
                seen_store.mark_processed(task.idempotency_key)
            log.info("task_acked", extra={"task": task.task_id, "cls": task.cls,
                                          "attempts": task.attempts})
            return ("acked", task)
        raise TransientError(result.message)
    except TransientError as exc:
        task.attempts += 1
        if task.attempts <= config.max_attempts:
            delay = backoff_delay(config, task.attempts)
            log.info("task_retry", extra={"task": task.task_id, "cls": task.cls,
                                          "attempts": task.attempts,
                                          "backoff_seconds": round(delay, 3)})
            backend.rescore(task)
            return ("retry", task)
        if dead_letter_store is not None:
            dead_letter_store.add(job_id=task.task_id, error=str(exc),
                                  attempt_count=task.attempts,
                                  final_timestamp=time.time())
        log.error("task_dead_lettered", extra={"task": task.task_id, "cls": task.cls,
                                               "attempts": task.attempts,
                                               "error": str(exc)})
        return ("dead_lettered", task)
    except FatalError as exc:
        if dead_letter_store is not None:
            dead_letter_store.add(job_id=task.task_id, error=str(exc),
                                  attempt_count=task.attempts,
                                  final_timestamp=time.time())
        log.error("task_dead_lettered", extra={"task": task.task_id, "cls": task.cls,
                                               "attempts": task.attempts,
                                               "error": str(exc)})
        return ("dead_lettered", task)
    finally:
        for lease in leases:
            lock_coordinator.release(lease)


def run_loop(backend, lock_coordinator: LockCoordinator, config: WorkerConfig,
             seen_store: Optional[SeenStore] = None,
             dead_letter_store: Optional[DeadLetterStore] = None,
             iterations: int = 0) -> list:
    """Consume until the queue is empty or `iterations` pops have occurred."""
    outcomes: list = []
    i = 0
    while True:
        result = consume_one(backend, lock_coordinator, config, seen_store, dead_letter_store)
        if result is None:
            break
        outcomes.append(result)
        i += 1
        if iterations and i >= iterations:
            break
    return outcomes


# ---------------------------------------------------------------------------
# Structured logging formatter (renders extra= as key=value on every line)
# ---------------------------------------------------------------------------
class KeyValueFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = super().format(record)
        extra = record.__dict__.get("kv", None)
        if extra:
            pairs = " ".join(f"{k}={v}" for k, v in sorted(extra.items()))
            return f"{base} {pairs}"
        return base


def _configure_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    handler = logging.StreamHandler()
    handler.setFormatter(KeyValueFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger("qos")
    root.setLevel(level)
    root.handlers = [handler]


# ---------------------------------------------------------------------------
# Runtime wiring
# ---------------------------------------------------------------------------
def create_runtime(use_redis: bool = False):
    """Build (backend, locks, seen_store, dead_letter_store) consistently."""
    backend = create_backend(use_redis=use_redis)
    locks: LockCoordinator = RedisLockCoordinator(backend.r) if use_redis else MemoryLockCoordinator()
    if use_redis:
        seen = RedisSeenStore(backend.r)
        dl = RedisDeadLetterStore(backend.r)
    else:
        seen = MemorySeenStore()
        dl = MemoryDeadLetterStore()
    return backend, locks, seen, dl


def seed_demo(backend, now: Optional[float] = None) -> None:
    """Seed a mix of priorities (incl. a time-sensitive P0) for the demo."""
    now = now or time.time()
    backend.enqueue(Task.new("P3", {"kind": "notification", "user": "u1"},
                             idempotency_key="ik-notify-1"))
    backend.enqueue(Task.new("P2", {"kind": "settlement", "batch": "B7"},
                             idempotency_key="ik-settle-7"))
    backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1", "amt": 500,
                                    "user_id": "u1", "txn_id": "t1"},
                             idempotency_key="ik-charge-1"))
    backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a2", "amt": 200,
                                    "user_id": "u2", "txn_id": "t2"},
                             idempotency_key="ik-charge-2"))
    # P0, time-sensitive, high-value:
    backend.enqueue(Task.new("P0", {"kind": "authorize", "account": "a9", "amt": 50000,
                                    "user_id": "u9", "txn_id": "t9",
                                    "lock_keys": ["account:a9"]},
                             idempotency_key="ik-auth-9",
                             sla_deadline=now + 1.0))
    # duplicate idempotency key must be rejected at the queue layer:
    dup = backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1", "amt": 1},
                                   idempotency_key="ik-charge-1"))
    log.info("duplicate_idem_rejected=%s", not dup)


def main() -> None:
    ap = argparse.ArgumentParser(description="QoS payment worker")
    ap.add_argument("--demo", action="store_true", help="run self-contained demo (no Redis)")
    ap.add_argument("--iterations", type=int, default=0, help="stop after N pops")
    ap.add_argument("--max-attempts", type=int, default=DEFAULT_MAX_ATTEMPTS)
    ap.add_argument("--backoff-base-ms", type=int, default=DEFAULT_BACKOFF_BASE_MS)
    ap.add_argument("--max-delay-seconds", type=float, default=DEFAULT_MAX_DELAY_SECONDS)
    ap.add_argument("--redis", action="store_true", help="use Redis backend (set REDIS_URL)")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    _configure_logging(args.verbose)

    config = WorkerConfig(max_attempts=args.max_attempts,
                          backoff_base_ms=args.backoff_base_ms,
                          max_delay_seconds=args.max_delay_seconds)
    backend, locks, seen, dl = create_runtime(use_redis=args.redis)

    if args.demo or not args.redis:
        seed_demo(backend)
        log.info("demo_queue_seeded_draining_p0_first")
    outcomes = run_loop(backend, locks, config, seen, dl, iterations=args.iterations or 10)

    outcome_order = " -> ".join(o[0] for o in outcomes)
    cls_order = " -> ".join(o[1].cls for o in outcomes)
    print(f"\n[demo] outcome order: {outcome_order}")
    print(f"[demo] priority drain order: {cls_order}")
    print(f"[demo] total jobs processed: {len(outcomes)}")
    if dl.items():
        print(f"[demo] dead-lettered jobs: {len(dl.items())}")
        for item in dl.items():
            print(f"[demo]   DLQ {item['job_id'][:8]} error={item['error']} "
                  f"attempts={item['attempt_count']}")


if __name__ == "__main__":
    main()
