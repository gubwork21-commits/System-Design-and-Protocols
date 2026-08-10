# Payment Platform — System Architecture Design

**Document owner:** Senior Staff Systems Architect
**Version:** 1.0
**Status:** Design baseline for implementation
**Target scale:** 50,000+ transactions per second (TPS) sustained, with ACID durability, global active–active deployment, and strict SLAs for money movement.

---

## 1. Executive Summary

The platform is a high-volume, multi-tenant payment processing system. It is built as a set of
**stateless edge and application services** in front of a **horizontally sharded, ACID-compliant
SQL data layer**, coordinated through a **QoS-weighted priority queue** so that time-sensitive and
high-value transactions always outrank routine batch and notification work.

The guiding principles are:

1. **Stateless edge, stateful core.** All request-handling tiers are horizontally scalable and
   keep no transaction state in memory. All authoritative state lives in ACID databases, making
   scale-out a matter of adding nodes.
2. **Prioritize, don't just queue.** The system distinguishes payment-critical work from
   batch/notification work and schedules them through a single weighted priority queue with
   anti-starvation aging, so high-value and latency-sensitive transactions preempt background load.
3. **Never lose money.** Distributed transaction integrity is handled with **orchestrated Sagas**
   for multi-service workflows, **an Outbox + idempotency-key pattern** for async side effects, and
   **distributed locking** for double-spend prevention — not optimistic bets.
4. **Defend every tenant.** Per-tenant quotas, token-bucket rate limits, circuit breakers and
   bulkheads isolate noisy neighbors during peak load.

---

## 2. High-Level Request Flow

**The canonical chain (linear view):**

```
Request → GSLB → Edge Load Balancer → Service Mesh → API Gateway
       → Priority Queue → QoS Worker → Database
```

Expanded with the data/control hop for every tier:

```
   Request
      │  (Anycast / DNS, geo + health routing)
      ▼
   GSLB  ── Global Accelerator, active–active regions
      │  (TCP/TLS 443)
      ▼
   Edge Load Balancer  ── Nginx / NLB (L4/L7, coarse rate limit)
      │  (mTLS)
      ▼
   Service Mesh  ── Istio + Envoy (authn, routing, retries, circuit break, per-tenant quota)
      │
      ▼
   API Gateway  ── validate · authn/z · enrich · tokenize · rate-limit · idempotency · persist intent
      │  (enqueue by class P0–P3)
      ▼
   Priority Queue  ── Redis Sorted Sets, weighted score = class_offset + aging + deadline
      │  (ZPOPMIN)
      ▼
   QoS Worker  ── lock(fencing) → validate → execute saga step → ack/retry/dead-letter
      │
      ▼
   Database  ── sharded ACID SQL (accounts, ledger, transactions, outbox, sagas)
```

The canonical path for a single payment request is:

```
                 ┌──────────────────────────────────────────────────────────────────────────────┐
                 │                              GLOBAL (GSLB)                                  │
                 │   Anycast IP / DNS · Global Accelerator · latency + health based routing    │
                 └──────────────────────────────────────────┬───────────────────────────────────┘
                                                            │  (routes to nearest healthy region)
                            ┌───────────────────────────────▼───────────────────────────────┐
                            │                      REGION  (active–active)                 │
                            │                                                               │
                            │   ┌──────────┐  HTTPS/mTLS  ┌───────────────────────────────┐  │
                            │   │  Edge LB  │────────────▶│         SERVICE MESH          │  │
                            │   │ (Nginx/NLB)│             │  ingress · authn · routing ·  │  │
                            │   └──────────┘              │  retries · circuit breaking   │  │
                            │                              └───────────────┬───────────────┘  │
                            │                                service call   │                 │
                            │   ┌───────────────────────────────▼───────────────────────────┐ │
                            │   │                   API GATEWAY / SERVICES                 │ │
                            │   │   validate · authn/z · enrich · tokenize · rate-limit     │ │
                            │   │   fraud-scan (async) · persist PENDING intent             │ │
                            │   └───────────────┬──────────────────────┬────────────────────┘ │
                            │          idempotency│                    │ enqueue (class)     │
                            │   ┌───────────────▼──────────────────────▼────────────────────┐ │
                            │   │              PRIORITY QUEUE  (Redis Sorted Sets)         │ │
                            │   │   P0 critical · P1 high · P2 normal · P3 low             │ │
                            │   └───────────────┬───────────────────────────────────────────┘ │
                            │                   │ weighted pop (ZPOPMIN)
                            │   ┌───────────────▼───────────────────────────────────────────┐ │
                            │   │           QoS WORKER POOL (horizontal autoscaler)         │ │
                            │   │   pop → lock(fencing) → execute saga step → ack/retry     │ │
                            │   └───────────────┬───────────────────────────────────────────┘ │
                            │                   │
                            │   ┌───────────────▼───────────────────────────────────────────┐ │
                            │   │   DISTRIBUTED SQL  (sharded · ACID · conn-pooled)         │ │
                            │   │   primary/commit · read replicas · cross-shard 2PC-lite    │ │
                            │   └────────────────────────────────────────────────────────────┘ │
                            └──────────────────────────────────────────────────────────────────┘
```

Same flow in Mermaid (renders on GitHub/editors):

```mermaid
flowchart LR
    C[Client] --> G[GSLB<br/>Anycast / Global Accelerator]
    G --> E[Edge LB<br/>Nginx / NLB]
    E --> M[Service Mesh<br/>Istio + Envoy]
    M --> A[API Gateway / Services<br/>validate · authn/z · rate-limit · idempotency]
    A -->|enqueue class| Q[Priority Queue<br/>Redis Sorted Sets P0-P3]
    Q -->|ZPOPMIN weighted| W[QoS Worker Pool<br/>lock -> saga step -> ack]
    W --> D[(Sharded ACID SQL<br/>PgBouncer pooled)]
    W -. outbox .-> B[Event Bus<br/>Kafka]
    B -. notifications/webhooks .-> C
```

**End-to-end narrative for one `POST /v1/charges`:**

1. **GSLB** resolves the client to the nearest healthy region (geo + health + latency), with
   anycast so a region failure reroutes in seconds without DNS TTL churn.
2. **Edge LB / Ingress** terminates TLS, applies coarse WAF/rate limits, and forwards to the mesh.
3. **Service Mesh** (Istio/Envoy) does mTLS, per-service routing, retry with exponential backoff,
   and circuit breaking. An **idempotency key** supplied by the client is validated here or at the API.
4. **API Gateway / Services** validates, enriches (FX, fees, limits), tokenizes card data, enforces
   **per-tenant rate limits and quotas at admission**, and **persists a "PENDING" intent row** in the
   account/transaction database under its idempotency key. Fraud scanning is dispatched
   **asynchronously** so it never blocks the hot path.
5. The API **enqueues** a task onto the **priority queue** — `class=P0` for real-time card
   authorization or high-value transfers, `class=P2` for settlement/batch.
6. A **QoS worker** pops the highest effective-priority task, acquires the required **distributed
   locks** (double-spend keys), runs the saga step, updates ACID state, and acks the task. Retries
   with backoff on failure; the outbox drives downstream events.
7. The client is responded to **synchronously only for P0** (SLA-critical); P1/P2 responses are
   returned via callback/webhook/async notification.

---

## 3. Multi-Tier Load Balancing (Requirement 1)

Three distinct layers, each addressing a different scale axis:

### 3.1 Global Server Load Balancing (GSLB)

| Concern | Strategy |
|---|---|
| Geographic steering | Anycast (Global Accelerator / Cloudflare / F5 GTM) + DNS latency/geo policy |
| Region failover | Active–active; health checks steer traffic away from degraded region in < ~5s |
| Load distribution | 60/40 primary/DR split, weighted by region capacity; sticky not required (stateless edge) |
| TLS | Terminate at edge; ACM/central cert mgmt |

Config lands in `infra/load-balancer/`.

### 3.2 Application-Level Load Balancing (L7)

Envoy at the mesh data plane, NLB at the TCP edge.

- **Algorithm:** least-request / P2C (power-of-two-choices) for lower tail latency vs round-robin.
- **Health checks:** active (periodic probes) + passive (envoy outlier detection → ejected).
- **Retries:** only on idempotent requests; capped (e.g., 2 retries) with jittered backoff.
- **Sticky sessions:** disabled (edge is stateless) except for exactly-once processing hints.

Config lands in `infra/load-balancer/envoy/` and `infra/load-balancer/nginx/`.

### 3.3 Database Connection Pooling

Databases are the concurrency bottleneck — pooling is non-negotiable.

- **Sidecar connection pools** at each application node (PostgreSQL `pgbouncer` in transaction
  mode, or language-native pools e.g. HikariCP / R2DBC / pgx pool) sized to `cores × k`.
- **Proxy pools** (PgBouncer transaction-mode) per shard to amortize connections under 50k TPS;
  each shard serves only a bounded connection budget.
- **Read replicas** absorb report/analytics reads; writes go to shard primaries only.
- **Warm pool + idle-timeout tuning** prevents connection churn from becoming a source of 5xxs.
- Connection **budgets per tenant** enforce the DB analogue of rate limiting (see §5).

---

## 4. Priority-Based Scheduling — QoS Worker System (Requirement 2)

### 4.1 Task classes

| Class | Examples | Base weight | Queue (ZSET) |
|---|---|---|---|
| **P0** — real-time, time-sensitive, high-value | Card authorization, RTP/UPI high-value, FX for a live order, reversal | 0 (front) | `q:pay:P0` |
| **P1** — standard payment | Normal purchase, wallet top-up | 1e6 | `q:pay:P1` |
| **P2** — batch/settlement | End-of-day settlement, reconciliation, escrow release | 2e6 | `q:pay:P2` |
| **P3** — notifications/analytics | Push/email/sms, webhook fan-out, reporting | 3e6 | `q:pay:P3` |

### 4.2 Weighted priority score

Redis **Sorted Sets** give us an atomic priority queue with `ZADD` (O(log n)) and `ZPOPMIN`
(atomic pop of highest-priority member). The score is a **dynamic value** recomputed on enqueue and
periodically re-scored so low-priority work **ages toward the front** (anti-starvation) and
**deadline-bound** work is pulled forward:

```
score = class_offset  +  aging(now, enqueued_at)  +  deadline_adjust(now, sla_deadline)
```

- `class_offset` keeps the classes strictly ordered (P0 first).
- `aging` decreases the score with time so nothing starves indefinitely.
- `deadline_adjust` subtracts a large discount when a task enters its SLA window so time-sensitive
  work jumps the queue even if it was enqueued as P1/P2.

Full math, worked examples, and the production code are in
[`docs/scheduling.md`](docs/scheduling.md) and [`services/worker/`](services/worker/).
**P0 work is *never* blocked by P1–P3 traffic; batch work only proceeds when capacity remains.**

---

## 5. Resource Management — Quotas & Rate Limiting (Requirement 3)

Defense against **noisy neighbors** and thundering herds:

| Mechanism | Implementation | Scope |
|---|---|---|
| **Rate limiting (ingress)** | Token-bucket via Redis, keyed by `tenant_id`, `api_key`, `IP`, `merchant_id`; sliding window for burst control | Edge LB + API |
| **Per-tenant TPS quota** | `tenant_id → allowed_tps`; reject/`429` over quota with retry-after; reserve headroom for P0 | API / worker admission |
| **Connection budgets** | Each tenant capped on DB connections & concurrent worker leases via a Redis quota counter | DB pool / worker |
| **Circuit breakers** | Envoy + per-dependency; trip on error-rate & latency thresholds; half-open recovery | Mesh |
| **Bulkheads / thread pools** | Isolated executor per dependency + per priority class so one slow dependency can't consume all worker threads | Workers |
| **Fair scheduling** | Weighted fair share across tenants within each class (per-tenant sub-queues or lease weighting) | Queue consumer |

The rule: **quotas are enforced at admission** (before work enters the priority queue) so a single
aggressive tenant cannot flood P0/P1 and crowd out everyone else.

---

## 6. Data Consistency Strategy (Requirement 4)

Payments demand strong guarantees for money movement. The system uses **the right tool per scope**:

### 6.1 Local state — ACID SQL

Each aggregate's authoritative state (account ledger, transaction intent, balance) lives in a
sharded **ACID SQL** store (PostgreSQL, or a distributed SQL like CockroachDB/YugabyteDB where
cross-node ACID is required). Sharding key: `merchant_id`/`account_id` so a single payment's hot
rows co-locate on one shard — minimizing distributed transactions.

### 6.2 Cross-service workflows — Orchestrated **Saga**

Where a payment spans multiple services (debit ledger → call PSP → credit ledger → notify), a
single **saga orchestrator** drives compensating-transaction steps:

```
BEGIN -> [Debit] -> [External PSP call] -> [Credit] -> [Notify] -> COMMIT(saga)
                                 |             |
                        failure -> compensating txn [Refund/Credit-back]
```

- **Orchestrated** (not choreographed): one coordinator = explicit ordering, easy rollback, auditable.
- **Compensating transactions** undo completed steps; external PSP calls are modeled as retryable +
  reconcilable (idempotency via the PSP's own transaction reference).

### 6.3 2PC — used only as a micro-optimization

Classic **2PC** is used **only** for short-lived, same-region, few-participant operations (e.g.,
atomically reserving balance across two co-located ledger partitions) where the coordinator
lifetime is milliseconds. It is **not** used for long workflows or across regions/SaaS boundaries.
Trade-off rationale and the outbox alternative are in [`docs/data_consistency.md`](docs/data_consistency.md).

### 6.4 Supporting patterns

- **Idempotency keys:** every money-moving API requires a client idempotency key; stored with the
  intent row so retries never double-charge.
- **Outbox pattern:** DB events (`outbox` table in the same ACID txn as the state change) →
  transaction log poller / CDC → event bus → downstream consumers. Guarantees at-least-once delivery.
- **Distributed locking (double-spend prevention):** Redis Redlock / etcd leases on
  `lock:balance:{account}` acquired before debit/credit; locks are **leased with TTL + fencing
  token** to prevent split-brain after GC pause (see §6.5).
- **Asynchronous for non-critical paths:** fraud scoring, notifications, reporting, webhooks all
  run off the queue/outbox, never on the request path.

### 6.5 Distributed locking for double-spend prevention

Two layered guards:

1. **Optimistic (last line):** the DB `UPDATE ... SET balance = balance - X WHERE balance >= X`
   is atomic and race-free at the shard level — the hard guarantee.
2. **Distributed lease (first line):** `lock:ledger:{account_id}` acquired with **fencing token**
   (`token = INCR(lock:ledger:seq)`). Before writing, the worker checks its token is still the
   latest (via Redis `GET`). A worker paused by GC holding a stale lock cannot clobber a newer
   write. Lock TTL (e.g., 30s) auto-releases on crash; fencing prevents misuse after pause.

---

## 7. Implementation Path — Repository Layout

The intended home for each concern (empty repo bootstrapped for this design):

```
repo/
├── ARCH_DESIGN.md                       # this document
├── README.md                            # repo overview & quickstart
├── docs/
│   ├── scheduling.md                    # QoS priority-queue deep dive (math + config)
│   └── data_consistency.md              # Saga / 2PC / outbox / locking deep dive
│
├── infra/                               # INFRASTRUCTURE-AS-CODE & load balancer configs
│   ├── load-balancer/
│   │   ├── envoy/envoy.yaml             # L7 LB: weighted clusters, circuit breaking, retry
│   │   └── nginx/nginx.conf             # edge reverse-proxy / TLS + rate-limit zones
│   ├── service-mesh/istio/              # mesh manifests
│   │   ├── virtual-service.yaml         # traffic split, retries, mTLS, outlier detection
│   │   └── quota-policy.yaml            # per-tenant admission quotas (QuotaSpec + EnvoyFilter)
│   ├── iac/terraform/                   # INFRASTRUCTURE-AS-CODE
│   │   ├── main.tf                      # providers + GSLB (Global Accelerator) + edge NLB
│   │   ├── eks.tf                       # EKS + class-scoped worker node groups
│   │   ├── redis.tf                     # Redis Cluster (replication, persistence, failover)
│   │   ├── database.tf                  # sharded PostgreSQL + PgBouncer sizing
│   │   ├── variables.tf / outputs.tf
│   └── schemas/payments.sql             # ACID DDL: accounts, ledger, transactions, outbox,
│                                        #   sagas, distributed_locks + partitioning
│
├── services/                            # WORKER / application services
│   ├── worker/
│   │   ├── priority_scheduler.py        # QoS scheduler (Redis Sorted Sets + in-mem fallback)
│   │   ├── worker.py                    # consumer loop: pop→lock→execute→ack/retry/dead-letter
│   │   ├── locking.py                   # distributed locks + fencing tokens
│   │   └── README.md
│   └── api/                             # API Gateway / auth services (stateless edge)
│       └── README.md
│
├── shared/                              # cross-service shared libs (idempotency, retry, quota)
└── tests/
    └── test_priority_scheduler.py       # unit tests for scheduler/locking/worker (8 categories)
```

**Where things live:**
- **Load Balancer configs** → `infra/load-balancer/`
- **Worker services** → `services/worker/`
- **Infrastructure-as-Code** → `infra/iac/`
- **Service mesh** → `infra/service-mesh/`
- **DB schema / data layer** → `infra/schemas/`

---

## 8. Capacity Model (headline math, 50k TPS)

- **Edges:** ≥ 2 regions × ≥ 3 AZs; stateless API pods horizontally scaled (K8s HPA on queue depth
  and CPU). 50k TPS ≈ tens of pods/region at single-digit ms per request.
- **Queue:** Redis Cluster (3–5 masters) → ~1M ops/sec aggregate headroom ≫ 50k TPS.
- **Workers:** autoscaled by **queue depth + backlog age**, sized so P0 drain latency stays < SLA.
  Worker pools separated per priority class to guarantee headroom for P0.
- **DB:** sharded by `account_id`; each shard sized for ~5–8k write TPS. ~8–12 shards for 50k TPS
  with 2× headroom. Connection pooling amortizes connections well below default limits.

Full assumptions, latencies, and a scaling calculator are in
[`docs/capacity_model.md`](docs/capacity_model.md).

---

## 9. Non-Functional Requirements (Summary)

| Attribute | Approach |
|---|---|
| Availability | Multi-region active–active, health-driven GSLB, circuit breakers, stateless edge |
| Durability | ACID SQL + WAL replication + backups; outbox guarantees event delivery |
| Consistency | Sagas + idempotency keys + outbox + fencing-token locks |
| Latency | P0 served synchronously; priority scheduling keeps P0 out of batch backlog |
| Security | mTLS in mesh, tokenization of PANs, network isolation, IAM least-privilege |
| Observability | Distributed tracing (OTel), metrics, logs, and saga-state dashboards |

---

*This document is the architectural contract. Deep dives, code, and config are linked inline and
in §7.*
