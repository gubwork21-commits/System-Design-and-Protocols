# QoS Worker Services

The **priority-scheduled, horizontally-scaled worker tier** that drains the Redis priority queue
and executes saga steps under distributed locks.

## Priority tiers (P0–P3)

| Tier | Meaning | Examples |
|---|---|---|
| **P0 — CRITICAL** | Real-time, time-sensitive, high-value; served first, never blocked | Card authorization, fraud checks, high-value transfers |
| **P1 — HIGH** | Standard payment processing | Normal purchase, withdrawal requests |
| **P2 — NORMAL** | Routine financial operations | Refunds, balance inquiries, account updates |
| **P3 — LOW** | Best-effort background work | Batch reports, statement generation, analytics events |

## Files

| File | Purpose |
|---|---|
| `priority_scheduler.py` | Weighted-priority scheduler. `RedisBackend` (Sorted Sets) for production; `MemoryBackend` for tests/demo. Score model in `compute_score`. |
| `locking.py` | Distributed locks with **fencing tokens** (`SET NX PX` + `INCR`) for double-spend prevention. `MemoryLockCoordinator` mirrors semantics locally. |
| `worker.py` | Consume loop: pop highest-priority task → acquire locks → execute idempotent step → ack/retry/dead-letter. |

## Run the demo (no Redis required)

```bash
python priority_scheduler.py       # enqueues P2/P0/P3/P1(+dup) and verifies P0→P1→P2→P3
python worker.py --demo            # drains a seeded queue P0-first
python worker.py --demo --iterations 100
```

## Run the tests

```bash
python -m pytest tests -q          # 17 tests across all 8 required categories
```

## Production (Redis)

```bash
export REDIS_URL=redis://.../0
python worker.py
```

Workers are deployed as K8s deployments, autoscaled by **queue depth + backlog age** (see
`docs/capacity_model.md`). P0 gets dedicated capacity plus a shared overflow pool that drains P0
first.

## Score model (summary)

```
score = class_offset (P0:0 … P3:3_000_000) + aging + deadline_adjust
```
Lower score = higher priority; `ZPOPMIN` returns it atomically. Full math in
`docs/scheduling.md`.
