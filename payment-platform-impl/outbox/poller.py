"""Reliable event publisher for the outbox table.

Polls ``outbox`` for ``status='pending'`` rows, publishes each event, and marks it
``published`` with a timestamp. In production ``publish`` would push to
Kafka/SNS; here it emits the payload as structured JSON logs. Graceful shutdown is
supported via a stop event checked between polls.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import text

from shared.config import get_settings
from shared.logging import emit, get_logger

logger = get_logger("outbox.poller")


class OutboxPoller:
    def __init__(self, db_get, interval: Optional[float] = None,
                 batch_size: Optional[int] = None, publish=None) -> None:
        self.db_get = db_get
        self.interval = interval if interval is not None else get_settings().OUTBOX_POLL_INTERVAL
        self.batch_size = batch_size if batch_size is not None else get_settings().OUTBOX_BATCH_SIZE
        self._publish = publish or self._default_publish

    async def _default_publish(self, event_id: str, aggregate_id: str,
                               event_type: str, payload: dict) -> None:
        # Production would push to Kafka/SNS here. We log the structured event.
        emit(logger, "outbox_published", event_id=event_id,
             aggregate_id=aggregate_id, event_type=event_type, payload=payload)

    async def poll_once(self) -> int:
        """Publish one batch of pending events. Returns the number published."""
        async with self.db_get()() as db:
            result = await db.execute(
                text("SELECT id, aggregate_id, event_type, payload FROM outbox "
                     "WHERE status = 'pending' ORDER BY created_at LIMIT :limit"),
                {"limit": self.batch_size},
            )
            rows = result.fetchall()
            published = 0
            for row in rows:
                event_id, aggregate_id, event_type, payload = row
                await self._publish(event_id, aggregate_id, event_type, payload)
                await db.execute(
                    text("UPDATE outbox SET status = 'published', published_at = :ts "
                         "WHERE id = :id"),
                    {"ts": datetime.now(timezone.utc), "id": event_id},
                )
                published += 1
            await db.commit()
            if published:
                emit(logger, "outbox_batch_published", count=published)
            return published

    async def run(self, stop_event: asyncio.Event) -> None:
        emit(logger, "outbox_poller_started", interval=self.interval, batch=self.batch_size)
        while not stop_event.is_set():
            await self.poll_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.interval)
            except asyncio.TimeoutError:
                continue
        emit(logger, "outbox_poller_stopped")

    async def shutdown(self) -> None:
        emit(logger, "outbox_poller_shutdown")


def _run_poller() -> None:
    """Production entry point: poll the outbox until SIGTERM."""
    import asyncio
    import signal

    from db.connection import get_sessionmaker
    from shared.config import get_settings

    settings = get_settings()
    poller = OutboxPoller(get_sessionmaker,
                          interval=settings.OUTBOX_POLL_INTERVAL,
                          batch_size=settings.OUTBOX_BATCH_SIZE)
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    loop.run_until_complete(poller.run(stop))


if __name__ == "__main__":  # pragma: no cover
    _run_poller()
