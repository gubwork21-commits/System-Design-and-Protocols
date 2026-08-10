"""
Unit tests for the QoS priority scheduler, distributed locking, and the worker loop.

Covers ALL 8 required categories:
  CATEGORY 1 — Priority ordering preserved on enqueue
  CATEGORY 2 — P0 always dequeued before P1, P2, P3
  CATEGORY 3 — Aging prevents starvation (score/priority improves over time)
  CATEGORY 4 — Duplicate idempotency key rejected
  CATEGORY 5 — Lock acquisition and fencing-token increment
  CATEGORY 6 — Lock release only by the owner (not another worker)
  CATEGORY 7 — Dead-letter after max retries exceeded (with metadata)
  CATEGORY 8 — MemoryBackend and RedisBackend (via FakeRedis) behave identically
"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "worker"))

from priority_scheduler import (  # noqa: E402
    Task, PriorityConfig, compute_score, create_backend, RedisBackend, MemoryBackend,
    DEFAULT_CLASS_OFFSET, DEFAULT_DEADLINE_DISCOUNT,
)
from locking import (  # noqa: E402
    MemoryLockCoordinator, RedisLockCoordinator, acquire_all, lock_key,
)
from worker import (  # noqa: E402
    WorkerConfig, consume_one, run_loop, TransientError, FatalError,
    MemorySeenStore, MemoryDeadLetterStore, RedisSeenStore, RedisDeadLetterStore,
)


# ===========================================================================
# Minimal in-memory Redis client mirroring the real API surface the backends use.
# Implements: zadd, zpopmin, zcard, zrange, sadd, sismember, srem, smembers,
# set(nx/px), get, incr, exists, delete, eval (compare-and-delete / pexpire).
# ===========================================================================
class FakeRedis:
    def __init__(self):
        self._z = {}      # key -> {member: score}
        self._s = {}      # key -> set of members
        self._str = {}    # key -> value
        self._cnt = {}    # key -> int

    # ---- sorted sets ----
    def zadd(self, key, mapping):
        self._z.setdefault(key, {}).update(mapping)
        return len(mapping)

    def zpopmin(self, key):
        bucket = self._z.get(key, {})
        if not bucket:
            return []
        member = min(bucket, key=bucket.get)
        score = bucket.pop(member)
        return [(member, score)]

    def zcard(self, key):
        return len(self._z.get(key, {}))

    def zrange(self, key, start, stop):
        items = sorted(self._z.get(key, {}).items(), key=lambda kv: kv[1])
        return [m for m, _ in items[start:stop + 1]] if start >= 0 else [m for m, _ in items]

    def delete(self, *keys):
        n = 0
        for k in keys:
            for store in (self._z, self._s, self._str):
                if k in store:
                    del store[k]
                    n += 1
        return n

    # ---- sets ----
    def sadd(self, key, member):
        s = self._s.setdefault(key, set())
        if member in s:
            return 0          # already present -> not newly added
        s.add(member)
        return 1

    def sismember(self, key, member):
        return 1 if member in self._s.get(key, set()) else 0

    def srem(self, key, member):
        if key in self._s and member in self._s[key]:
            self._s[key].discard(member)
            return 1
        return 0

    def smembers(self, key):
        return set(self._s.get(key, set()))

    # ---- strings / counters ----
    def set(self, key, value, nx=False, ex=None, px=None):
        if nx and key in self._str:
            return False
        self._str[key] = value
        return True

    def get(self, key):
        return self._str.get(key)

    def incr(self, key):
        self._cnt[key] = self._cnt.get(key, 0) + 1
        return self._cnt[key]

    def exists(self, *keys):
        return sum(1 for k in keys
                   if k in self._str or k in self._s or k in self._z)

    def eval(self, lua, numkeys, *args):
        key, *rest = args
        if "pexpire" in lua:
            token, ms = rest
            return 1 if self.get(key) == token else 0
        # compare-and-delete
        token = rest[0]
        if self.get(key) == token:
            self.delete(key)
            return 1
        return 0


# ===========================================================================
# CATEGORY 1 & 2 — Priority ordering / P0 always first
# ===========================================================================
class PriorityOrderTest(unittest.TestCase):
    def setUp(self):
        self.b = MemoryBackend()
        self.b.clear()

    def test_category1_enqueue_preserves_priority_ordering(self):
        # Enqueue in deliberately scrambled order; drain must follow priority.
        for cls_ in ["P3", "P0", "P1", "P2"]:
            self.b.enqueue(Task.new(cls_, {"kind": cls_}))
        popped = [self.b.pop_highest().cls for _ in range(4)]
        self.assertEqual(popped, ["P0", "P1", "P2", "P3"])

    def test_category2_p0_dequeued_before_p1_p2_p3(self):
        for _ in range(40):
            self.b.enqueue(Task.new("P2", {"kind": "settlement"}))
            self.b.enqueue(Task.new("P3", {"kind": "notify"}))
            self.b.enqueue(Task.new("P1", {"kind": "charge"}))
        self.b.enqueue(Task.new("P0", {"kind": "authorize", "amt": 99999}))
        self.assertEqual(self.b.pop_highest().cls, "P0")

    def test_fifo_within_class(self):
        t1 = Task.new("P1", {"kind": "a"})
        t2 = Task.new("P1", {"kind": "b"})
        t2.enqueued_at = t1.enqueued_at + 0.01
        self.b.enqueue(t2)
        self.b.enqueue(t1)
        self.assertEqual(self.b.pop_highest().payload["kind"], "a")


# ===========================================================================
# CATEGORY 3 — Aging prevents starvation
# ===========================================================================
class AgingTest(unittest.TestCase):
    def test_category3_priority_improves_over_time(self):
        # Lower score == higher priority. As time passes the aging term grows,
        # so a waiting job's effective priority strictly improves (score decreases).
        enqueued_at = 1000.0
        s_now = compute_score("P3", enqueued_at, now=enqueued_at, sla_deadline=None)
        s_later = compute_score("P3", enqueued_at, now=enqueued_at + 10_000, sla_deadline=None)
        s_much_later = compute_score("P3", enqueued_at, now=enqueued_at + 40_000,
                                     sla_deadline=None)
        # effective priority increases as the wait grows
        self.assertLess(s_later, s_now)
        self.assertLess(s_much_later, s_later)

    def test_category3_aged_p3_outranks_fresh_p2(self):
        now = time.time()
        aged_p3 = Task.new("P3", {"kind": "notify"})
        aged_p3.enqueued_at = now - 200 * DEFAULT_CLASS_OFFSET["P2"]  # huge wait
        fresh_p2 = Task.new("P2", {"kind": "settlement"})
        self.b = MemoryBackend()
        self.b.enqueue(fresh_p2)
        self.b.enqueue(aged_p3)
        self.assertEqual(self.b.pop_highest().cls, "P3")

    def test_deadline_adjustment_pulls_forward(self):
        now = time.time()
        p1 = Task.new("P1", {"kind": "settlement"})
        p1.enqueued_at = now
        p1.sla_deadline = now + 0.1  # inside SLA window
        s = compute_score("P1", p1.enqueued_at, now, p1.sla_deadline)
        self.assertLess(s, DEFAULT_CLASS_OFFSET["P0"])  # beats even P0 offset


# ===========================================================================
# CATEGORY 4 — Duplicate idempotency key rejected
# ===========================================================================
class IdempotencyTest(unittest.TestCase):
    def test_category4_duplicate_idempotency_key_rejected(self):
        for backend in (MemoryBackend(), RedisBackend(FakeRedis())):
            ok1 = backend.enqueue(Task.new("P1", {"kind": "charge"}, idempotency_key="ik-1"))
            ok2 = backend.enqueue(Task.new("P1", {"kind": "charge"}, idempotency_key="ik-1"))
            self.assertTrue(ok1)
            self.assertFalse(ok2)          # rejected
            self.assertTrue(backend.is_pending("ik-1"))
            backend.pop_highest()          # pop frees the in-flight guard
            self.assertFalse(backend.is_pending("ik-1"))


# ===========================================================================
# CATEGORY 5 & 6 — Locking / fencing tokens / owner-only release
# ===========================================================================
class LockingTest(unittest.TestCase):
    def test_category5_lock_acquisition_and_fencing_token_increment(self):
        lc = RedisLockCoordinator(FakeRedis())
        l1 = lc.acquire(lock_key("u1", "t1"))
        l2 = lc.acquire(lock_key("u2", "t2"))
        self.assertIsNotNone(l1)
        self.assertIsNotNone(l2)
        self.assertGreater(l1.token, 0)          # positive integer
        self.assertGreater(l2.token, l1.token)   # strictly increasing
        # same key can't be re-acquired while held
        self.assertIsNone(lc.acquire(lock_key("u1", "t1")))

    def test_category6_release_only_by_owner(self):
        from types import SimpleNamespace
        for coord in (MemoryLockCoordinator(), RedisLockCoordinator(FakeRedis())):
            key = lock_key("u1", "t1")
            owner = coord.acquire(key)
            self.assertTrue(coord.validate(owner))
            # a foreign "worker B" lease with a different token must NOT release it
            foreign = SimpleNamespace(key=key, token=owner.token + 9999,
                                      expires_at=owner.expires_at)
            coord.release(foreign)
            self.assertTrue(coord.validate(owner))   # still held by owner
            # after the real owner releases, the key is acquirable again
            coord.release(owner)
            self.assertIsNotNone(coord.acquire(key))

    def test_lock_key_format(self):
        self.assertEqual(lock_key("user-1", "txn-99"), "lock:pay:user-1:txn-99")

    def test_acquire_all_atomic(self):
        lc = MemoryLockCoordinator()
        leases = acquire_all(lc, [lock_key("u1", "t1"), lock_key("u2", "t2")])
        self.assertIsNotNone(leases)
        self.assertIsNone(acquire_all(lc, [lock_key("u1", "t1"), lock_key("u3", "t3")]))


# ===========================================================================
# CATEGORY 7 — Dead-letter after max retries (with metadata)
# ===========================================================================
class WorkerTest(unittest.TestCase):
    def test_category7_dead_letter_after_max_retries_with_metadata(self):
        import worker as wmod
        original = wmod.execute_step

        def failing_step(task):
            raise TransientError("gateway 5xx")

        wmod.execute_step = failing_step
        try:
            backend = MemoryBackend()
            cfg = WorkerConfig(max_attempts=2)
            dl = MemoryDeadLetterStore()
            seen = MemorySeenStore()
            backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1"},
                                     idempotency_key="ik-fail"))
            lc = MemoryLockCoordinator()
            for _ in range(cfg.max_attempts + 1):
                consume_one(backend, lc, cfg, seen, dl)
            self.assertEqual(len(dl.items()), 1)
            meta = dl.items()[0]
            self.assertEqual(meta["attempt_count"], cfg.max_attempts + 1)
            self.assertIn("job_id", meta)
            self.assertIn("error", meta)
            self.assertIn("final_timestamp", meta)
            self.assertIsNone(backend.pop_highest())  # queue drained
        finally:
            wmod.execute_step = original

    def test_worker_layer_idempotency_skips_repeat(self):
        backend = MemoryBackend()
        seen = MemorySeenStore()
        dl = MemoryDeadLetterStore()
        lc = MemoryLockCoordinator()
        backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1"},
                                 idempotency_key="ik-dup"))
        # process once -> acked
        o1, _ = consume_one(backend, lc, WorkerConfig(), seen, dl)
        self.assertEqual(o1, "acked")
        # a duplicate with the same key is skipped, not re-executed
        backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1"},
                                 idempotency_key="ik-dup"))
        o2, _ = consume_one(backend, lc, WorkerConfig(), seen, dl)
        self.assertEqual(o2, "skipped_idempotent")

    def test_ack_and_lock_release_on_success(self):
        backend = MemoryBackend()
        lc = MemoryLockCoordinator()
        backend.enqueue(Task.new("P1", {"kind": "charge", "account": "a1"},
                                 idempotency_key="ik-ok"))
        outcome, _ = consume_one(backend, lc, WorkerConfig())
        self.assertEqual(outcome, "acked")
        self.assertIsNotNone(lc.acquire("account:a1"))  # lock released


# ===========================================================================
# CATEGORY 8 — MemoryBackend and RedisBackend behave identically
# ===========================================================================
class BackendEquivalenceTest(unittest.TestCase):
    def _seed(self, backend):
        backend.enqueue(Task.new("P3", {"kind": "notify"}))
        backend.enqueue(Task.new("P1", {"kind": "charge"}))
        backend.enqueue(Task.new("P0", {"kind": "authorize", "amt": 50000}))
        backend.enqueue(Task.new("P2", {"kind": "refund"}))
        backend.enqueue(Task.new("P3", {"kind": "report"}))
        backend.enqueue(Task.new("P1", {"kind": "withdrawal"}))

    def test_category8_identical_drain_order(self):
        mem = MemoryBackend()
        red = RedisBackend(FakeRedis())
        self._seed(mem)
        self._seed(red)
        mem_order = [mem.pop_highest().cls for _ in range(6)]
        red_order = [red.pop_highest().cls for _ in range(6)]
        self.assertEqual(mem_order, red_order)
        self.assertEqual(mem_order, ["P0", "P1", "P1", "P2", "P3", "P3"])

    def test_category8_identical_idempotency_behavior(self):
        for backend in (MemoryBackend(), RedisBackend(FakeRedis())):
            self.assertTrue(backend.enqueue(Task.new("P0", {"a": 1}, idempotency_key="ik-x")))
            self.assertFalse(backend.enqueue(Task.new("P0", {"a": 2}, idempotency_key="ik-x")))

    def test_category8_identical_seen_and_deadletter(self):
        red = FakeRedis()
        mem_seen, red_seen = MemorySeenStore(), RedisSeenStore(red)
        for s in (mem_seen, red_seen):
            self.assertFalse(s.is_processed("ik-z"))
            s.mark_processed("ik-z")
            self.assertTrue(s.is_processed("ik-z"))     # seen after mark
        mem_dl, red_dl = MemoryDeadLetterStore(), RedisDeadLetterStore(red)
        for d in (mem_dl, red_dl):
            d.add("job1", "boom", 4, 1234567890.0)
            self.assertEqual(len(d.items()), 1)
            self.assertEqual(d.items()[0]["error"], "boom")
            self.assertEqual(d.items()[0]["attempt_count"], 4)


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__])
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    print(f"\n=== TEST RESULT: {result.testsRun} tests, "
          f"{len(result.failures)} failures, {len(result.errors)} errors ===")
    sys.exit(0 if result.wasSuccessful() else 1)
