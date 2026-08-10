"""Priority scheduler tests: ordering, P0-first, idempotency dedup."""

from __future__ import annotations

from worker.scheduler import MemoryBackend, RedisBackend, create_task


async def _drain(backend) -> list:
    order = []
    while True:
        task = await backend.dequeue()
        if task is None:
            break
        order.append(task.priority)
    return order


async def test_priority_ordering_preserved_on_enqueue():
    backend = MemoryBackend()
    # Enqueue out of order: P2, P0, P3, P1.
    await backend.enqueue(create_task(2, "ik-2", {"type": "batch"}))
    await backend.enqueue(create_task(0, "ik-0", {"type": "authorize"}))
    await backend.enqueue(create_task(3, "ik-3", {"type": "batch"}))
    await backend.enqueue(create_task(1, "ik-1", {"type": "process_payment"}))
    assert await _drain(backend) == [0, 1, 2, 3]


async def test_p0_always_dequeued_first():
    backend = MemoryBackend()
    for p in (1, 2, 3):
        for _ in range(10):
            await backend.enqueue(create_task(p, None, {"type": "batch"}))
    await backend.enqueue(create_task(0, None, {"type": "authorize"}))
    first = await backend.dequeue()
    assert first is not None and first.priority == 0


async def test_duplicate_idempotency_key_rejected():
    backend = MemoryBackend()
    assert await backend.enqueue(create_task(1, "test-idem-001", {"type": "process_payment"})) is True
    assert await backend.enqueue(create_task(1, "test-idem-001", {"type": "process_payment"})) is False
    assert await backend.length("P1") == 1


async def test_memory_and_redis_backends_drain_identically():
    from tests.conftest import FakeRedis

    mem = MemoryBackend()
    red = RedisBackend(FakeRedis())
    for backend in (mem, red):
        await backend.enqueue(create_task(3, "ik-3", {"type": "batch"}))
        await backend.enqueue(create_task(0, "ik-0", {"type": "authorize"}))
        await backend.enqueue(create_task(1, "ik-1", {"type": "process_payment"}))
        await backend.enqueue(create_task(2, "ik-2", {"type": "refund"}))
    assert await _drain(mem) == await _drain(red) == [0, 1, 2, 3]
