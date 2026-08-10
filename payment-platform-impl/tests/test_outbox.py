"""Outbox poller tests: pending rows are published and batch size is respected."""

from __future__ import annotations

from sqlalchemy import text

from db.connection import get_sessionmaker
from db.models import OutboxEvent
from outbox.poller import OutboxPoller


async def _seed_events(count: int) -> None:
    async with get_sessionmaker()() as db:
        for i in range(count):
            db.add(OutboxEvent(aggregate_id=f"agg-{i}", event_type=f"event.{i}", payload={"i": i}))
        await db.commit()


async def test_pending_rows_are_marked_published_after_poll(db_engine):
    await _seed_events(3)
    published = []

    async def pub(event_id, aggregate_id, event_type, payload):
        published.append((event_id, event_type))

    poller = OutboxPoller(get_sessionmaker, interval=0, batch_size=100, publish=pub)
    count = await poller.poll_once()
    assert count == 3
    assert len(published) == 3

    async with get_sessionmaker()() as db:
        rows = (await db.execute(text("SELECT status FROM outbox"))).fetchall()
        assert all(r[0] == "published" for r in rows)


async def test_batch_size_respected(db_engine):
    await _seed_events(250)
    published = []

    async def pub(event_id, aggregate_id, event_type, payload):
        published.append(event_id)

    poller = OutboxPoller(get_sessionmaker, interval=0, batch_size=100, publish=pub)
    count = await poller.poll_once()
    assert count == 100          # batch size respected: only 100 of 250 in one poll
    assert len(published) == 100

    # Draining continues in batches until the queue is empty.
    count2 = await poller.poll_once()
    count3 = await poller.poll_once()
    assert count2 == 100
    assert count3 == 50          # final partial batch
    assert len(published) == 250
