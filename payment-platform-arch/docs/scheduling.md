# QoS Priority Scheduling — Deep Dive

How the system schedules 50k TPS of heterogeneous work so that **high-value / time-sensitive
transactions always win over batch and notification work**, without starving the background.

---

## 1. Why Redis Sorted Sets?

A Sorted Set (`ZSET`) gives us the exact primitives a payment scheduler needs, atomically:

| Operation | Use |
|---|---|
| `ZADD key score member` | Enqueue a task with a priority score (O(log n)) |
| `ZPOPMIN key` | Atomically pop the **highest-priority** member (lowest score) |
| `ZSCORE` / `ZRANGE` | Inspect / re-score |
| `ZADD` with new score | Aging re-score & deadline bump |
| Lua `EVAL` | Atomic pop + lease to prevent TOCTOU |

Because `ZPOPMIN` is atomic and ordered, **no distributed coordination is needed to pick the next
task** — the store serializes it. This is the battle-tested Redis priority-queue pattern and easily
handles ~10× our target TPS on a small Redis Cluster.

> **Broker alternative:** Kafka models priority via per-priority partitioned topics + weighted
> consumer assignment, but it has no global ordering and low-priority topics can lag. Redis ZSET
> is the cleaner fit here; Kafka is used for the *outbox* event bus instead (see
> `data_consistency.md`).

---

## 2. Priority classes

One ZSET per class keeps class ordering cheap and lets us set independent consumer capacity:

| Class | Typical work | Base offset |
|---|---|---|
| **P0 — CRITICAL** | Authorization requests, fraud checks, high-value transfers | `0` |
| **P1 — HIGH** | Standard payment processing, withdrawal requests | `1_000_000` |
| **P2 — NORMAL** | Refunds, balance inquiries, account updates | `2_000_000` |
| **P3 — LOW** | Batch reports, statement generation, analytics events | `3_000_000` |

Workers are grouped into **class-scoped pools** with dedicated capacity, plus a **shared overflow
pool** that drains P0 first — guaranteeing P0 headroom regardless of P1–P3 backlog.

---

## 3. The dynamic score function

```
score = class_offset  +  aging(now, enqueued_at)  +  deadline_adjust(now, sla_deadline)
```

| Term | Formula | Effect |
|---|---|---|
| `class_offset` | fixed per class | P0 always ahead of P1; never blocked |
| `aging` | `-(now - enqueued_at) / AGING_COEFF_SECONDS` | older tasks drift toward front (anti-starvation) |
| `deadline_adjust` | `-DEADLINE_DISCOUNT` if `(sla_deadline - now) < DEADLINE_WINDOW_SEC`, else `0` | pulls near-deadline work to the front |

### 3.1 Worked examples for every tier (default constants)

`AGING_COEFF_SECONDS = 100`, `DEADLINE_WINDOW_SEC = 5`, `DEADLINE_DISCOUNT = 3_000_000`.

Formula: `score = class_offset − (now − enqueued_at)/100 − [3_000_000 if inside SLA window]`

**P0 — CRITICAL (fresh authorization, no deadline):**
```
score = 0 − 0/100 − 0 = 0                      <- lowest possible base, drained first
```

**P1 — HIGH (fresh standard payment, no deadline):**
```
score = 1_000_000 − 0/100 − 0 = 1_000_000      <- strictly behind P0
```

**P2 — NORMAL (fresh refund, no deadline):**
```
score = 2_000_000 − 0/100 − 0 = 2_000_000      <- behind P1, ahead of P3
```

**P3 — LOW (fresh report, no deadline):**
```
score = 3_000_000 − 0/100 − 0 = 3_000_000      <- highest base, drained last
```

**P3 after waiting 200 s (aging):**
```
score = 3_000_000 − 200/100 = 2_999_998        <- drifted up slightly; class gap intact
```

**P3 after ~115 days (≈10^7 s):** aging ≈ −100_000 ⇒ score ≈ 2_900_000 — still below P2's
baseline until ~115 days of waiting, then it crosses into the P2 range. This is the **starvation
prevention backstop** (nothing is ever permanently blocked), not a normal operating path.

**P1 inside its SLA window (remaining < 5 s):**
```
score = 1_000_000 − ~0 − 3_000_000 = −2_000_000   <- below P0 offset 0 -> jumps to front
```

**Enqueue-time ordering across all classes:**

```
score =  base offset   (fresh tasks, no deadline)
P0  :        0          <- lowest, drained first
P1  :  1_000_000
P2  :  2_000_000
P3  :  3_000_000        <- highest, drained last
```

### 3.2 Aging over time (ASCII)

Lower score = higher priority. Each class starts at its offset and its effective score **decreases
linearly** (priority rises) as it waits, at rate `1/100` per second. The horizontal dotted line is
the **starvation-prevention threshold** — when a low-priority job's declining score crosses the
next class's baseline, it is finally scheduled ahead of that class's fresh work.

```
effective score (y)   ▲  lower score = higher priority; drained first
                      │
   3_000_000  ──╱─────┐  P3 baseline ──────────────────────────────
   2_900_000  ─╱──────┘  P3 after ~115d  . . . crosses into P2 range
   2_000_000  ─────────── P2 baseline ─────────────────────────────
   1_000_000  ─────────── P1 baseline ─────────────────────────────
           0  ─────────── P0 baseline ─────────────────────────────
      −2_000_000 ───────── P1 near-deadline (deadline bump) ───────
                      └────┬─────────┬──────────┬──────────┬─────────▶ time (x)
                        enqueue    minutes     hours     days

   P3 line:  3_000_000 ──── 2_999_998 ─── 2_999_400 ── 2_913_600 (slope −1/100 per s)
   ▲ starvation-prevention threshold = the next class baseline (2_000_000 for P3→P2)
```

> At the default 1e6 class gap and −0.01/s slope, a P3 task takes ~115 days to reach the P2
> threshold — the classes stay effectively separated over any realistic horizon, yet a job is
> never *permanently* starved. That long tail is deliberate: it is a safety backstop, not a
> normal scheduling path.

### 3.3 Deadline adjustment

Recomputed on a periodic re-score pass (e.g., every 500 ms) and on enqueue. A task enters its SLA
window when `remaining < DEADLINE_WINDOW_SEC`; it then receives a `-3_000_000` discount, placing it
ahead of even P0. This is what makes a **time-sensitive P1/P2** (e.g., a deadline-bound settlement)
jump the queue automatically.

---

## 4. Configuration reference

Every tunable parameter, its type, default, and effect. Scheduler weights live in
`PriorityConfig` (`services/worker/priority_scheduler.py`); worker policy in `WorkerConfig`
(`services/worker/worker.py`). All overridable at runtime / via env.

| Parameter | Type | Default | Effect |
|---|---|---|---|
| `class_offsets` | `Dict[str, float]` | `{P0:0, P1:1e6, P2:2e6, P3:3e6}` | Base score offset per tier; sets strict class ordering |
| `aging_coeff_seconds` | `float` | `100.0` | Rank-equivalent seconds per waiting second (aging slope) |
| `deadline_window_seconds` | `float` | `5.0` | How close to a deadline triggers the bump (avoids churn) |
| `deadline_discount` | `float` | `3_000_000` | Score discount applied inside the SLA window |
| `WorkerConfig.max_attempts` | `int` | `3` | Retry limit before a job is dead-lettered |
| `WorkerConfig.backoff_base_ms` | `int` | `50` | Exponential backoff base (2^n) |
| `WorkerConfig.max_delay_seconds` | `float` | `5.0` | Cap on the backoff delay (with jitter) |
| `WorkerConfig.idle_poll_ms` | `int` | `10` | Idle poll interval when the queue is empty |

**Tuning guidance:** the class gap (1e6) must stay ≫ realistic aging drift (≈ months) yet small
enough that `deadline_discount` (3e6) can leap classes. Tune via observability — per-class backlog
age, P0 drain latency, deadline-miss rate.

---

## 5. Worker pool sizing (per priority tier)

| Tier | Share of 50k TPS | Pool size (per region) | Autoscale on |
|---|---|---|---|
| P0 | ~40% | 60–100 workers | `q:pay:P0` backlog age > 100 ms |
| P1 | ~40% | 40–70 workers | `q:pay:P1` backlog age rising |
| P2 | ~15% | 15–30 workers | `q:pay:P2` backlog age rising |
| P3 | ~5% | 5–15 workers | `q:pay:P3` backlog age rising |
| Overflow (drains P0 first) | — | 20–40 workers | any backlog age breach |

Pools are **isolated** (bulkhead) so a P3 backlog can never consume P0 worker capacity. Full sizing
math in `docs/capacity_model.md`.

---

## 6. Behavior when Redis is unavailable (fallback)

**Fail-closed vs fail-open decision (money movement):** the queue is *optional infrastructure* for
accepting a request, but it is on the critical path for *processing*. The rule:

- **New P0/P1 money-movement → FAIL-CLOSED**: if Redis is down, do not silently drop a charge.
  The API persists the intent row (ACID) and returns a retryable 503; work resumes on recovery.
- **P2/P3 background work → FAIL-OPEN (degraded)**: best-effort jobs (reports, notifications) are
  simply delayed; their absence causes no money loss.

Step-by-step during a production Redis outage:

1. **Detection.** The scheduler/API observes Redis connection errors or cluster failover in
   progress; the edge begins returning 503 with `Retry-After` for P0/P1 while persisting intents.
2. **No silent promotion.** `MemoryBackend` is **NOT** promoted to a production broker. It is a
   single-process, in-memory stand-in; promoting it would break exactly-once/high-availability and
   could duplicate or lose work across the cluster. It exists solely for local parity/dev/tests.
3. **Buffer.** In-flight and accepted intents are durable in the sharded ACID DB; the outbox holds
   their events. No ack is ever sent for an uncommitted step (idempotency keys make replay safe).
4. **Recovery.** Redis Cluster fails over to a replica and reattaches; workers resume popping.
5. **Replay/drain.** Buffered intents are reconciled by the workers' replay path — the unique
   idempotency key + stored step results make re-running a completed step a no-op.

**Correctness guarantee:** no task is acknowledged until its saga step has committed (outbox), so
tasks can be safely re-enqueued/replayed after any outage. See `data_consistency.md` §6.

---

## 7. Correctness & safety

- **Atomic pop + re-enqueue:** pop, lease, and re-enqueue-on-failure are combined to avoid TOCTOU.
- **Idempotent execution:** tasks carry an idempotency key; re-running a committed step is a no-op.
- **Backpressure:** if P0 backlog age exceeds a threshold, the edge throttles **new P1–P3 admission**
  (not P0) via rate-limit policy — protecting the SLA-critical path.
- **Observability:** per-class backlog count, backlog age, drain latency, deadline-miss rate, and
  dead-letter count are first-class OTel metrics.
