"""Distributed locking with fencing tokens.

Same interface as ``payment-platform-arch/services/worker/locking.py`` but async
and Redis-native. ``RedisLockCoordinator`` uses ``SET NX PX`` with an ``INCR``
fencing-token counter; ``MemoryLockCoordinator`` mirrors it for tests/local dev.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Optional


def lock_key(user_id: str, transaction_id: str) -> str:
    """Canonical lock key for double-spend prevention on (user, transaction)."""
    return f"lock:pay:{user_id}:{transaction_id}"


@dataclass
class Lease:
    key: str
    owner_token: str
    fencing_token: int
    expires_at: float


class BaseLockCoordinator:
    async def acquire(self, key: str, owner_token: str, ttl_ms: int) -> Optional[Lease]: ...
    async def extend(self, key: str, owner_token: str, additional_ms: int) -> bool: ...
    async def release(self, key: str, owner_token: str) -> bool: ...
    async def validate(self, key: str, owner_token: str) -> bool: ...


class MemoryLockCoordinator(BaseLockCoordinator):
    """Zero-dependency, thread-safe fallback mirroring Redis lock semantics."""

    def __init__(self) -> None:
        self._locks: dict = {}
        self._seq = threading.Lock()
        self._counter = 0
        self._guard = threading.RLock()

    async def acquire(self, key: str, owner_token: str, ttl_ms: int) -> Optional[Lease]:
        with self._guard:
            now = time.time()
            held = self._locks.get(key)
            if held and held[1] > now:
                return None
            with self._seq:
                self._counter += 1
                token = self._counter
            self._locks[key] = (token, now + ttl_ms / 1000.0)
            return Lease(key, owner_token, token, now + ttl_ms / 1000.0)

    async def extend(self, key: str, owner_token: str, additional_ms: int) -> bool:
        with self._guard:
            now = time.time()
            held = self._locks.get(key)
            if held is None or held[1] <= now:
                return False
            self._locks[key] = (held[0], now + additional_ms / 1000.0)
            return True

    async def release(self, key: str, owner_token: str) -> bool:
        with self._guard:
            held = self._locks.get(key)
            if held is None or held[1] <= time.time():
                return False
            del self._locks[key]
            return True

    async def validate(self, key: str, owner_token: str) -> bool:
        with self._guard:
            held = self._locks.get(key)
            return held is not None and held[1] > time.time()


class RedisLockCoordinator(BaseLockCoordinator):
    """Distributed locks on Redis (async). SET NX PX + INCR fencing tokens."""

    COUNTER_KEY = "impl:lock:counter"

    def __init__(self, redis_client) -> None:
        self.r = redis_client

    @classmethod
    def _key(cls, key: str) -> str:
        return f"impl:lock:{key}"

    async def acquire(self, key: str, owner_token: str, ttl_ms: int) -> Optional[Lease]:
        fencing = await self.r.incr(self.COUNTER_KEY)
        ok = await self.r.set(self._key(key), owner_token, nx=True, px=ttl_ms)
        if not ok:
            return None
        return Lease(key, owner_token, fencing, time.time() + ttl_ms / 1000.0)

    async def extend(self, key: str, owner_token: str, additional_ms: int) -> bool:
        lua = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('pexpire', KEYS[1], ARGV[2])
        else
            return 0
        end
        """
        res = await self.r.eval(lua, 1, self._key(key), owner_token, additional_ms)
        return bool(res)

    async def release(self, key: str, owner_token: str) -> bool:
        lua = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """
        res = await self.r.eval(lua, 1, self._key(key), owner_token)
        return bool(res)

    async def validate(self, key: str, owner_token: str) -> bool:
        current = await self.r.get(self._key(key))
        return current == owner_token
