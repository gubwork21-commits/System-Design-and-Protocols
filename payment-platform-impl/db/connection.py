"""Async SQLAlchemy engine and session factory.

``setup_database`` (re)configures the engine so tests can point at an in-memory
SQLite database without restarting the process. In production the engine is
created from ``DATABASE_URL`` at import time.
"""

from __future__ import annotations

from typing import AsyncGenerator, Optional

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import StaticPool

from shared.config import get_settings

_engine: Optional[AsyncEngine] = None
_sessionmaker: Optional[async_sessionmaker] = None


def setup_database(url: str, **engine_kwargs) -> AsyncEngine:
    """Create/replace the async engine and sessionmaker."""
    global _engine, _sessionmaker
    if url.startswith("sqlite"):
        # SQLite in-memory requires a shared StaticPool across sessions.
        engine_kwargs.setdefault("poolclass", StaticPool)
        engine_kwargs.setdefault("connect_args", {"check_same_thread": False})
    _engine = create_async_engine(url, echo=False, **engine_kwargs)
    _sessionmaker = async_sessionmaker(_engine, class_=AsyncSession, expire_on_commit=False)
    return _engine


def init_default() -> AsyncEngine:
    # Lazily create the engine from DATABASE_URL. Tests call setup_database()
    # (e.g. with SQLite) before this ever runs, so no production driver is needed
    # locally unless the app is actually started.
    if _engine is None:
        setup_database(get_settings().DATABASE_URL)
    return _engine


def get_sessionmaker() -> async_sessionmaker:
    if _sessionmaker is None:
        init_default()
    return _sessionmaker  # type: ignore[return-value]


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency that yields a database session."""
    async with get_sessionmaker()() as session:
        yield session
