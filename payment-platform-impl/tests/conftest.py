"""Pytest fixtures: async in-memory SQLite DB, FakeRedis, HTTP client, helpers.

Tests run with zero external services (no real Postgres or Redis).
"""

from __future__ import annotations

import pytest_asyncio
from httpx import ASGITransport, AsyncClient


class FakeRedis:
    """Async in-memory Redis stand-in supporting the ops the platform uses."""

    def __init__(self) -> None:
        self._str: dict = {}
        self._z: dict = {}
        self._sets: dict = {}
        self._list: dict = {}
        self._counter: dict = {}

    # strings
    async def get(self, key): return self._str.get(key)

    async def set(self, key, value, nx=False, ex=None, px=None):
        if nx and key in self._str:
            return False
        self._str[key] = value
        return True

    async def incr(self, key):
        self._counter[key] = self._counter.get(key, 0) + 1
        return self._counter[key]

    async def expire(self, key, ttl):
        if key in self._str or key in self._counter:
            return 1
        return 0

    async def delete(self, *keys):
        n = 0
        for k in keys:
            for store in (self._str, self._z, self._sets, self._list):
                if k in store:
                    del store[k]
                    n += 1
            if k in self._counter:
                del self._counter[k]
                n += 1
        return n

    async def exists(self, *keys):
        return sum(1 for k in keys if k in self._str or k in self._z or k in self._sets
                   or k in self._list or k in self._counter)

    async def ping(self): return True

    # sorted sets
    async def zadd(self, key, mapping):
        self._z.setdefault(key, {}).update(mapping)
        return len(mapping)

    async def zpopmin(self, key):
        bucket = self._z.get(key, {})
        if not bucket:
            return []
        member = min(bucket, key=bucket.get)
        score = bucket.pop(member)
        return [(member, score)]

    async def zcard(self, key): return len(self._z.get(key, {}))

    # sets
    async def sadd(self, key, member):
        s = self._sets.setdefault(key, set())
        if member in s:
            return 0
        s.add(member)
        return 1

    async def sismember(self, key, member):
        return 1 if member in self._sets.get(key, set()) else 0

    async def smembers(self, key):
        return set(self._sets.get(key, set()))

    async def srem(self, key, member):
        if member in self._sets.get(key, set()):
            self._sets[key].discard(member)
            return 1
        return 0

    # lists
    async def lpush(self, key, value):
        self._list.setdefault(key, []).insert(0, value)
        return 1

    async def lrange(self, key, start, stop):
        vals = self._list.get(key, [])
        return vals[start:stop + 1] if start >= 0 else vals[start:]

    # lua (compare-and-delete / pexpire)
    async def eval(self, lua, numkeys, *args):
        key, *rest = args
        if "pexpire" in lua:
            token, ms = rest
            return 1 if self._str.get(key) == token else 0
        token = rest[0]
        if self._str.get(key) == token:
            await self.delete(key)
            return 1
        return 0


@pytest_asyncio.fixture
async def db_engine():
    from db.connection import setup_database
    from db.models import Base

    engine = setup_database("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine


@pytest_asyncio.fixture
async def fake_redis():
    return FakeRedis()


@pytest_asyncio.fixture
async def client(db_engine, fake_redis):
    from api.main import app

    app.state.redis = fake_redis
    app.state.rate_limits = {}
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest_asyncio.fixture
async def create_account(db_engine):
    from db.connection import get_sessionmaker
    from db.models import Account

    async def _create(owner, currency="USD", balance=0.0):
        async with get_sessionmaker()() as db:
            acct = Account(owner_id=owner, currency=currency, balance=balance, status="active")
            db.add(acct)
            await db.commit()
            await db.refresh(acct)
            return acct

    return _create
