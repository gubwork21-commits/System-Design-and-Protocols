# Data Consistency — Distributed Transactions, Locking & Asynchrony

Payments can never silently lose money. This document specifies the consistency guarantees and the
exact mechanisms that deliver them under 50k TPS and multi-service workflows.

---

## 1. Guiding rule: *local strong, distributed sagas*

- **Within one aggregate/shard** → plain ACID SQL transactions. This is the default and covers most
  money movement (a single payment's ledger rows co-locate on one shard by keying on `account_id`).
- **Across services / shards / regions** → never one big distributed transaction. Use an
  **orchestrated Saga** for the workflow, an **outbox** for async side effects, and **distributed
  locks + fencing tokens** for double-spend prevention.
- **2PC is the exception, not the default** (see §4).

---

## 2. Orchestrated Saga pattern

### 2.1 Shape

A saga coordinator owns a workflow and executes steps, recording progress in a `saga` table. Each
step has a **forward action** and a **compensating action**.

```
Saga: "ChargeMerchantCard"
  step 1  Debit(ledger, account)          comp: ReverseDebit(ledger, account)
  step 2  Authorize(psp_gateway, token)   comp: Void(psp_gateway, auth_ref)
  step 3  Credit(ledger, merchant)        comp: ReverseCredit(ledger, merchant)
  step 4  CommitSaga / Notify
```

On failure at step *n*, the coordinator executes `comp(n-1) … comp(1)` in reverse. The saga state
machine persists in ACID storage so it survives coordinator crash and resumes via a poller.

### 2.2 Why orchestrated, not choreographed

| | Orchestrated | Choreographed |
|---|---|---|
| Ordering | Explicit, single coordinator | Implicit, event-driven |
| Rollback | Central, auditable | Distributed, harder to reason about |
| Observability | One saga trace | Many event hops |
| Coupling | Coordinator knows workflow | Services decoupled but harder to debug |

For money movement we favor **explicit ordering + central rollback**, so: **orchestrated**.

### 2.3 Compensating external calls

External gateways are **retryable + reconcilable**, never assumed transactional:
- Store the gateway's own transaction reference (auth/void ref) with the saga step.
- Use **idempotency keys** for every gateway call; retries are safe.
- A daily **reconciliation job** detects and repairs gateway/ledger drift (a compensating saga step).

---

## 3. Supporting patterns

### 3.1 Idempotency keys (mandatory)

Every money-moving API requires a client-supplied `Idempotency-Key`. The intent row is stored under
`(tenant_id, idempotency_key)` with a UNIQUE constraint, so:

- Duplicate requests return the already-computed result instead of double-charging.
- Worker retries re-run as no-ops when the step already committed.

### 3.2 Outbox pattern (at-least-once async)

When a DB state change must trigger downstream events (webhook, notification, ledger event):

```
BEGIN;
  -- apply the authoritative state change
  INSERT INTO outbox (event_id, aggregate_id, type, payload, created_at) VALUES (...);
COMMIT;   -- state + outbox row commit atomically
```

- A **CDC / outbox poller** publishes `outbox` rows to the event bus (Kafka).
- Consumers apply events **idempotently** (dedupe by `event_id`).
- Guarantees: no event is lost if the DB committed; no event is double-applied.

### 3.3 Idempotency enforcement — API **and** worker layer

Idempotency is enforced in **two places** so a retry is safe no matter where it is replayed:

| Layer | Mechanism | Purpose |
|---|---|---|
| **API (admission)** | Require `Idempotency-Key`; persist intent row under `UNIQUE(tenant_id, idempotency_key)`; **enqueue rejects a duplicate in-flight key** | Block duplicate requests before they enter the queue |
| **Worker (execution)** | Every step records its result under the transaction's idempotency key; re-running a committed step returns the stored result (no-op) | Makes worker retries / queue replays safe |

The queue backend additionally guards in-flight dedup (Redis `SET NX` key / in-memory set), so two
concurrent identical requests cannot both be processed. The durable guarantee is the DB `UNIQUE`
constraint + stored result.

### 3.4 Distributed locking + fencing (double-spend prevention)

Two layers:

**Layer A — DB atomic conditional update (the hard backstop):**

The exact statement (matches `accounts` in `infra/schemas/payments.sql`):

```sql
UPDATE accounts
   SET balance = balance - :amount,
       version = version + 1,
       updated_at = now()
 WHERE account_id = :account_id
   AND currency   = :currency
   AND balance    >= :amount;
```

**Why this is always safe:** the `WHERE balance >= :amount` guard is evaluated atomically by the
single shard holding that row. Two concurrent debits for the same account are serialised by the
row lock, so neither can overdraw — the second update simply affects zero rows. Even if the
distributed lock (Layer B) were somehow bypassed or stale, this is the hard, race-free guarantee
that a payment is never executed without sufficient funds (double-spend is impossible at the data
layer). `version` is bumped for optimistic-concurrency awareness and audit.

**Layer B — distributed lease with fencing token (the coordination guard):**

```
token = INCR("lock:ledger:seq")          -- global monotonic fencing token (dedicated counter)
acquire = SET lock:pay:{user}:{txn} token NX PX 30000   -- TTL lease, 30s
before_write: GET lock:pay:{user}:{txn}
   if current_token != my_token: ABORT  -- a stale writer must not clobber a newer one
```

- Lock TTL auto-releases after crash → no deadlock.
- **Fencing token** defeats the classic split-brain: a worker paused by a long GC pause holding a
  stale lock is detected (its token is no longer current) and its write is rejected.

---

## 4. When 2PC *is* used (and when it is not)

**2PC pros:** atomic commit across participants with a coordinator; simple correctness proof.
**2PC cons:** coordinator is a synchronous single point; locks held across the whole transaction;
poor availability and poor latency under partitions — exactly wrong for 50k TPS and multi-region.

Policy:

- **Use 2PC** only for **short-lived, same-region, ≤2–3 participant** ops where cross-shard atomic
  writes are genuinely required and the coordinator lives for milliseconds (e.g., atomic
  reserve across two co-located ledger partitions). Implemented as a thin 2PC-lite over the DB
  (`PREPARE/COMMIT`) with a short timeout and an automated recovery of in-doubt transactions.
- **Do NOT use 2PC** for long-running workflows, cross-region operations, or anything touching
  external SaaS/gateways. Those are Sagas + outbox + reconciliation.

> **Distributed SQL shortcut:** if we deploy CockroachDB/YugabyteDB, cross-node ACID is native and
> the app never needs 2PC at all — worth evaluating against operational cost.

### 4.1 Trade-off comparison: Saga vs 2PC vs Outbox-only

| Dimension | **Orchestrated Saga + Outbox** (default) | **2PC** (restricted) | **Outbox-only** |
|---|---|---|---|
| **Consistency** | Eventual across services; strong within each ACID step | Strong atomicity across all participants at commit | Single-writer atomicity only |
| **Latency** | Step-by-step, bounded per step; no long txn | Higher — locks held for whole 2PC window | Low |
| **Failure mode** | Step fails → run compensating steps (no global rollback) | Any participant fails → whole txn aborts/blocked | Event lost if consumer never reads outbox row |
| **Recovery** | Compensating txns + persisted saga state | Recovery of in-doubt transactions required | Replay outbox events |
| **Complexity** | Moderate (saga state machine + compensations) | Simple proof, hard ops | Simple, but no multi-service workflows |
| **When to use** | **Default for cross-service money movement** | Only short, same-region, ≤2–3 participant, ms-long atomic ops | Only single-service side effects (covered by Saga steps) |

**Decision:** Sagas for workflows, outbox inside every step for reliable async, 2PC only for the
rare co-located short critical section. This maximizes availability and keeps 50k TPS feasible.

---

## 5. Non-critical-path work is async (by design)

The following are **never** on the synchronous request path — they are enqueued or outboxed so the
hot path stays single-digit-ms:

- Fraud scoring / risk review
- Notifications (push/sms/email), webhooks
- Reporting, analytics, reconciliation
- Log/audit enrichment

This is enforced by construction: the API only persists intent + enqueues; everything else is a
consumer of the queue or outbox.

---

## 6. Failure-handling summary

| Failure | Mechanism |
|---|---|
| Worker crash mid-step | Task lease TTL → re-enqueued; step idempotent → safe rerun |
| Gateway call fails | Bounded retry with backoff; compensating saga on exhaustion |
| Duplicate request | Idempotency key → same result returned |
| Split-brain writer | Fencing token check before write |
| Lost event | Outbox + CDC; at-least-once delivery |
| Cross-service inconsistency | Orchestrated saga rollback + daily reconciliation |
| Coordinator crash | Persisted saga state resumed by poller |
