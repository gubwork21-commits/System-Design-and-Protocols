"""Worker consume-loop tests: P0-first ordering, retry, dead-letter, graceful shutdown."""

from __future__ import annotations

import asyncio

from shared.exceptions import RetryableError
from worker.consumer import MemorySeenStore, Worker, WorkerConfig
from worker.dead_letter import MemoryDeadLetterStore
from worker.locking import MemoryLockCoordinator
from worker.scheduler import MemoryBackend, create_task


class RecordingHandler:
    def __init__(self) -> None:
        self.calls = []

    async def handle(self, job, db):
        self.calls.append(job["priority"])


class FlakyHandler:
    def __init__(self, fail_times: int) -> None:
        self.fail_times = fail_times
        self.calls = 0

    async def handle(self, job, db):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RetryableError("transient failure")


class AlwaysFailHandler:
    def __init__(self) -> None:
        self.calls = 0

    async def handle(self, job, db):
        self.calls += 1
        raise RetryableError("always fails")


class SlowHandler:
    def __init__(self) -> None:
        self.calls = 0

    async def handle(self, job, db):
        await asyncio.sleep(0.05)
        self.calls += 1


def _no_backoff_config(**kw) -> WorkerConfig:
    kw.setdefault("base_delay", 0)
    kw.setdefault("max_delay", 0)
    kw.setdefault("jitter", False)
    return WorkerConfig(**kw)


async def test_p0_processed_before_p1_p2_p3():
    scheduler = MemoryBackend()
    handler = RecordingHandler()
    for p in (3, 0, 1, 2):
        await scheduler.enqueue(create_task(p, None, {"type": "process_payment"}))
    worker = Worker(scheduler, MemoryLockCoordinator(), {"process_payment": handler},
                    config=_no_backoff_config(max_attempts=3))
    await worker.run(asyncio.Event(), exit_when_empty=True)
    assert handler.calls == [0, 1, 2, 3]


async def test_failed_job_retried_up_to_max_then_ack():
    scheduler = MemoryBackend()
    handler = FlakyHandler(fail_times=2)  # fails twice, succeeds on 3rd
    await scheduler.enqueue(create_task(1, "ik-retry", {"type": "process_payment"}))
    worker = Worker(scheduler, MemoryLockCoordinator(), {"process_payment": handler},
                    config=_no_backoff_config(max_attempts=3))
    await worker.run(asyncio.Event(), exit_when_empty=True)
    assert handler.calls == 3  # two failures + one success


async def test_exceeded_retries_go_to_dead_letter():
    scheduler = MemoryBackend()
    handler = AlwaysFailHandler()
    dl = MemoryDeadLetterStore()
    await scheduler.enqueue(create_task(1, "ik-dl", {"type": "process_payment"}))
    worker = Worker(scheduler, MemoryLockCoordinator(), {"process_payment": handler},
                    dead_letter=dl, config=_no_backoff_config(max_attempts=2))
    await worker.run(asyncio.Event(), exit_when_empty=True)
    items = await dl.items()
    assert len(items) == 1
    entry = items[0]
    assert entry["job_id"]
    assert entry["error_message"]
    assert entry["attempt_count"] == 2
    assert entry["final_timestamp"]
    assert entry["original_payload"]


async def test_graceful_shutdown_completes_in_flight_job():
    scheduler = MemoryBackend()
    handler = SlowHandler()
    await scheduler.enqueue(create_task(1, "ik-slow", {"type": "process_payment"}))
    worker = Worker(scheduler, MemoryLockCoordinator(), {"process_payment": handler},
                    config=_no_backoff_config(max_attempts=3))
    stop = asyncio.Event()
    task = asyncio.create_task(worker.run(stop))
    await asyncio.sleep(0.02)      # let the in-flight job start
    stop.set()                     # request shutdown mid-job
    await asyncio.wait_for(task, timeout=2)
    assert handler.calls == 1      # in-flight job completed before stopping


async def test_worker_marks_idempotency_on_success():
    scheduler = MemoryBackend()
    handler = RecordingHandler()
    seen = MemorySeenStore()
    await scheduler.enqueue(create_task(1, "ik-ok", {"type": "process_payment"}))
    worker = Worker(scheduler, MemoryLockCoordinator(), {"process_payment": handler},
                    seen=seen, config=_no_backoff_config(max_attempts=3))
    await worker.run(asyncio.Event(), exit_when_empty=True)
    assert await seen.is_processed("ik-ok") is True
