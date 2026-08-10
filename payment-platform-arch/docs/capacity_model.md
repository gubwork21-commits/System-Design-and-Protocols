# Capacity Model — Sizing to 50k TPS

Answers the five sizing questions. **All numbers are pre-deployment estimates** — validate with load
tests (k6/Locust) before finalizing.

## Assumptions

- Mixed workload: ~40% P0 (authorize/high-value), ~40% P1 (standard), ~20% P2/P3 (batch/notify).
- Median request CPU cost at API tier ≈ 1–2 ms-core; worker saga step ≈ 5–15 ms-core.
- Writes dominate the hot path; reads go to replicas.
- Target 2× headroom on every tier; P0 p99 drain latency < 250 ms.

---

## Q1 — How many worker instances sustain 50k TPS?

```
TPS per worker ≈ 1 / (step CPU)  ≈ 1 / 10 ms  ≈ 100 tasks/s per single core (conservative)
Workers needed = 50,000 × 2 (headroom) / 100 ≈ 1,000 worker cores
               ≈ 250–350 pods at 3–4 cores each, spread across regions & classes
```

With the per-class isolation from `docs/scheduling.md`, allocate:

| Tier | Pods/region (≈3–4 cores) |
|---|---|
| P0 | 60–100 |
| P1 | 40–70 |
| P2 | 15–30 |
| P3 | 5–15 |
| Overflow (drains P0 first) | 20–40 |

## Q2 — What Redis cluster topology supports this throughput?

```
Per-sorted-set ops @ 50k TPS: 50k enqueue + 50k pop + ~50k re-score ≈ 150k ZSET ops/s
ZPOPMIN throughput per master (cache.r6g.large) ≈ 40–50k ops/s
Masters needed = 150k / 45k ≈ 4  →  use 5 masters for headroom + key locality

Topology:  Redis Cluster, 5 masters (shards) × 2 replicas each  =  15 nodes
           hash-tagged keys {q:pay:P0..P3} spread across the 5 masters
Total cluster capacity ≈ 5 × 45k ≈ 225k ZSET ops/s  vs  our ~150k/s  →  ~1.5× margin,
and the actual enqueue/pop is split per class so per-key load is far lower. Non-bottleneck.

Failover: automatic_failover_enabled + multi-AZ; replicas absorb read/re-score traffic.
Persistence: AOF everysec + maxmemory-policy allkeys-lru (queue data is replay-safe via
             idempotency keys, so eviction never corrupts money movement).
```

Fencing-token counter and idempotency guards use hash-tagged keys to stay in-cluster.

## Q3 — Database shard count and connection pool size?

```
Shard write budget      ≈ 5,000–8,000 write TPS per shard primary
Shards needed           = 50,000 × 2 (headroom) / 7,000 ≈ 14  →  size for ~16 shards/region
Shard key               = account_id / merchant_id (co-locates a payment's hot rows)

Connection pooling (PgBouncer, TRANSACTION mode):
  Standard sizing formula:  pool_size = (core_count × 2) + effective_spindle_count
  For a db.r6g.2xlarge (8 vCPU, ~4k IOPS provisioned ≈ 6 effective spindles):
      pool_size = (8 × 2) + 6 = 22 conns/shard  →  round to ~24 with burst reserve
  Across 16 shards ≈ 16 × 24 ≈ 384 active pooled connections (well under RDS limits).
  Concurrent ops sanity check @ 50k TPS: 50,000 × avg-txn-hold(~10 ms) ≈ 500 in-flight,
  spread across shards ≈ 31 conns/shard — covered by the 24–50 conn budget per shard.
  Transaction mode means an idle worker frees its connection immediately (no leak at scale).
```

## Q4 — CPU/memory envelope per service at p95 load?

| Service | CPU (p95) | Memory (p95) | Basis |
|---|---|---|---|
| Edge LB (Nginx/Envoy) | 8–16 cores/node × 3 nodes | 8–16 GiB/node | TLS + L7 routing |
| API pod | 2–3 cores | 512 MiB–1 GiB | stateless; small heap |
| QoS worker pod | 3–4 cores | 1–2 GiB | per-task CPU + in-flight state |
| Redis (per master) | ~3–4 cores | ~8 GiB | queue + locks + rate data |
| DB shard (2xlarge) | ~8 cores | ~32 GiB | + memory-tuned buffers |

## Q5 — Autoscaling triggers: metric → threshold → response → cooldown

| Metric | Scale-Up Threshold | Scale-Down Threshold | Response | Cooldown |
|---|---|---|---|---|
| API CPU | > 70% for 5 min | < 40% for 10 min | HPA scale-up API pods | 3 min up / 10 min down |
| `q:pay:P0` backlog age | > 100 ms | < 30 ms for 5 min | HPA scale-up P0 workers (dedicated) | 1 min up / 5 min down |
| Any class backlog age | > SLA p95 | < 30% of p95 for 10 min | Scale that class pool | 2 min up / 10 min down |
| P0 backlog rising, pool at max | P0 age > 250 ms | — | Throttle P1–P3 admission at edge (protect P0) | immediate |
| DB shard write TPS | > 80% of budget | < 50% for 30 min | Re-shard (key-range split) / add shard | manual |
| Connection pool utilization | > 80% | < 50% for 10 min | Add PgBouncer node / raise pool | 5 min |
| Worker CPU | > 70% | < 35% for 10 min | HPA scale-up that class | 2 min up / 10 min down |

---

## Scaling calculator (spreadsheet-ready)

| Tier | Unit | Per-unit cap | Count @50k TPS ×2 headroom |
|---|---|---|---|
| API pod | 1 core | ~600 TPS | ~170 |
| Redis master | — | ~150k ops/s (our need) | 5 |
| P0 worker | 1 core | ~100 tasks/s | ~1000 cores |
| DB shard | 1 primary | ~7k write TPS | ~16 |
| Read replica per shard | 1 | ~10k read TPS | 2–3 |
| Region | — | 50% of load | 2+ |
