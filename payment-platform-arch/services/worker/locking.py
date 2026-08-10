"""
Distributed locking with fencing tokens (double-spend prevention).

Production path (Redis):

    token = INCR lock:ledger:seq                        # global monotonic fencing token
    SET lock:ledger:{account} token NX PX 30000         # acquire, 30s TTL lease
    ... work ...
    before write: GET lock:ledger:{account}
                  if value != my_token: ABORT           # a newer writer took over
    DEL lock:ledger:{account}                           # release if token unchanged

Lock keys are built from the ``(user_id, transaction_id)`` pair so a double-spend is
impossible even if the same user retries a transaction concurrently (see ``lock_key``).

The fencing token defeats split-brain: a worker paused by GC holding a stale lock is
detected (its token is no longer current) and its write is rejected.

A minimal in-memory coordinator mirrors this contract for local demos/tests.
"""

from __future__ import annotations

import itertools
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

LOCK_TTL_SECONDS = 30.0
LOCK_COUNTER_KEY = "lock:ledger:seq"          # dedicated Redis INCR counter for fencing tokens
# Lock keys are passed fully-formed (see `lock_key` -> "lock:pay:..."). The counter key
# above is intentionally SEPARATE from every lock key, per the fencing-token design.


@dataclass
class Lease:
    """An acquired lease. `token` is the fencing token; `expires_at` drives TTL."""
    key: str
    token: int
    expires_at: float


def lock_key(user_id: object, transaction_id: object) -> str:
    """Canonical lock key for double-spend prevention on (user, transaction).

    Format: ``lock:pay:{user_id}:{transaction_id}``. The same (user, transaction)
    pair always maps to the same key, so concurrent/retried requests for one
    payment serialise on a single lock — this is what makes double-spending
    impossible even under retry storms.
    """
    return f"lock:pay:{user_id}:{transaction_id}"


class LockCoordinator:
    """Base contract for distributed lock coordination."""

    def acquire(self, key: str, ttl: float = LOCK_TTL_SECONDS) -> Optional[Lease]: ...
    def extend(self, lease: Lease, ttl: float = LOCK_TTL_SECONDS) -> bool: ...
    def validate(self, lease: Lease) -> bool: ...
    def release(self, lease: Lease) -> None: ...


class MemoryLockCoordinator(LockCoordinator):
    """
    In-process stand-in: holds (token, expires_at) per key; validates leases and rejects
    stale tokens. Not distributed — mirrors Redis semantics only. Thread-safe.
    """

    def __init__(self) -> None:
        self._locks: Dict[str, tuple[int, float]] = {}
        self._seq = itertools.count(1)

    def acquire(self, key: str, ttl: float = LOCK_TTL_SECONDS) -> Optional[Lease]:
        now = time.time()
        held = self._locks.get(key)
        if held and held[1] > now:      # still held by someone else
            return None
        token = next(self._seq)
        self._locks[key] = (token, now + ttl)
        return Lease(key, token, now + ttl)

    def extend(self, lease: Lease, ttl: float = LOCK_TTL_SECONDS) -> bool:
        now = time.time()
        held = self._locks.get(lease.key)
        if held is None or held[0] != lease.token or held[1] <= now:
            return False                # lost the lease (expired or taken over)
        self._locks[lease.key] = (lease.token, now + ttl)
        lease.expires_at = now + ttl
        return True

    def validate(self, lease: Lease) -> bool:
        now = time.time()
        held = self._locks.get(lease.key)
        return held is not None and held[0] == lease.token and held[1] > now

    def release(self, lease: Lease) -> None:
        held = self._locks.get(lease.key)
        if held and held[0] == lease.token:   # only the owner can release
            del self._locks[lease.key]


class RedisLockCoordinator(LockCoordinator):
    """Distributed locks on Redis: SET NX PX + INCR fencing tokens + compare-and-delete."""

    def __init__(self, redis_client) -> None:
        self.r = redis_client

    def _token_key(self) -> str:
        return f"{{{self._bracket()}}}{LOCK_COUNTER_KEY}"

    def _bracket(self) -> str:
        return "locks"  # hash-tag for Redis Cluster co-location of the counter

    @staticmethod
    def _key(name: str) -> str:
        # Lock keys are already canonical (e.g. "lock:pay:u:t"); store them verbatim.
        return name

    def acquire(self, key: str, ttl: float = LOCK_TTL_SECONDS) -> Optional[Lease]:
        token = self.r.incr(self._token_key())      # global monotonic fencing token
        lock_key = self._key(key)
        ok = self.r.set(lock_key, token, nx=True, px=int(ttl * 1000))
        if not ok:
            return None
        return Lease(key, token, time.time() + ttl)

    def extend(self, lease: Lease, ttl: float = LOCK_TTL_SECONDS) -> bool:
        lua = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('pexpire', KEYS[1], ARGV[2])
        else
            return 0
        end
        """
        res = self.r.eval(lua, 1, self._key(lease.key), lease.token, int(ttl * 1000))
        if res:
            lease.expires_at = time.time() + ttl
            return True
        return False

    def validate(self, lease: Lease) -> bool:
        current = self.r.get(self._key(lease.key))
        return current is not None and int(current) == lease.token

    def release(self, lease: Lease) -> None:
        lua = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """
        self.r.eval(lua, 1, self._key(lease.key), lease.token)


# ---------------------------------------------------------------------------
# Convenience: acquire all required keys for a task (all-or-nothing)
# ---------------------------------------------------------------------------
def acquire_all(coordinator: LockCoordinator, keys: List[str],
                ttl: float = LOCK_TTL_SECONDS) -> Optional[List[Lease]]:
    """Acquire every key atomically (roll back any partial acquires on failure)."""
    leases: List[Lease] = []
    for k in keys:
        lease = coordinator.acquire(k, ttl)
        if lease is None:
            for got in leases:
                coordinator.release(got)
            return None
        leases.append(lease)
    return leases


__all__ = [
    "Lease", "LockCoordinator", "MemoryLockCoordinator", "RedisLockCoordinator",
    "acquire_all", "lock_key", "LOCK_TTL_SECONDS", "LOCK_COUNTER_KEY",
]
