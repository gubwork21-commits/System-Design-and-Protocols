# Payment Platform — High-Volume Backend

![CI](https://github.com/gubwork21-commits/System-Design-and-Protocols/actions/workflows/tests.yml/badge.svg)

A highly scalable, fault-tolerant backend architecture for a high-volume payment application,
designed for **50,000+ transactions/second (TPS)** with **ACID compliance**, strict **QoS priority
scheduling**, **multi-tier load balancing**, and **fair per-tenant resource sharing**.

## What problem this solves

Financial workloads have to move money at high concurrency while never losing or double-spending a
single cent, and without letting one tenant's traffic or background batch work starve the 
SLA-critical path. This repo delivers that: a request flow from GSLB → edge LB → service mesh → API
→ QoS priority queue → workers → sharded ACID DB, with distributed locking, idempotency, and Sagas.

## Repository structure

```
ARCH_DESIGN.md                 Master architecture document (flow, layers, decisions)
README.md                      This file
docs/
├── scheduling.md              QoS priority-queue deep dive (score math, config, fallback)
├── data_consistency.md        Saga / 2PC / Outbox / fencing-token strategy
└── capacity_model.md          Sizing math to 50k TPS (workers, Redis, DB, autoscale)
infra/
├── load-balancer/             Edge + L7 LB configs (Envoy, Nginx)
├── service-mesh/              Istio: mTLS, retries, circuit breaking, per-tenant quotas
├── iac/terraform/             Infrastructure-as-Code (GSLB, EKS, Redis, sharded DB)
└── schemas/payments.sql       ACID schema: accounts, ledger, transactions, outbox, sagas, locks
services/
├── worker/                    QoS scheduler (Redis Sorted Sets + in-memory fallback),
│                              distributed locking w/ fencing tokens, worker consume loop
└── api/                       Stateless edge API/auth services (design)
shared/                        Cross-service shared libs (idempotency, retry, quota) [stub]
tests/                         Unit tests for scheduler, locking, worker
```

## Run the scheduler locally (MemoryBackend, zero dependencies)

```bash
cd services/worker
python3 priority_scheduler.py       # enqueues P2/P0/P3/P1(+dup) and verifies P0→P1→P2→P3
python3 worker.py --demo            # drains a seeded mixed-priority queue P0-first
python3 worker.py --demo --iterations 100
```

No Redis is required — the scheduler falls back to a thread-safe in-memory backend. To use Redis,
set `REDIS_URL` and drop `--demo`.

## Run the full test suite

```bash
python3 -m pytest tests -q          # 17 tests across all 8 required categories
```

## Deploy the infrastructure

1. **Terraform (GSLB + EKS + Redis + sharded DB):**
   ```bash
   cd infra/iac/terraform
   terraform init
   terraform plan -var-file=prod.tfvars     # set vpc_id, subnet ids, dr_edge_nlb_arn
   terraform apply                          # outputs: accelerator DNS, cluster, endpoints
   ```
2. **Point kubectl at the cluster** (from `terraform output eks_cluster_endpoint`):
   ```bash
   aws eks update-kubeconfig --name $(terraform output -raw eks_cluster_name)
   ```
3. **Install Istio** and apply the mesh + quota policies:
   ```bash
   istioctl install --set profile=default
   kubectl apply -f infra/service-mesh/istio/
   ```
4. **Deploy the workers/API** (from their images) with class-scoped HPA, pointing at the Redis
   config endpoint and ledger shard endpoints from `terraform output`.

## Deep-dive documents

| Doc | Read for |
|---|---|
| [ARCH_DESIGN.md](ARCH_DESIGN.md) | Complete request flow + all four core requirements |
| [docs/scheduling.md](docs/scheduling.md) | Priority score math, worked examples, fallback behavior |
| [docs/data_consistency.md](docs/data_consistency.md) | Saga vs 2PC vs Outbox, fencing tokens, idempotency |
| [docs/capacity_model.md](docs/capacity_model.md) | How many workers/Redis/DB shards for 50k TPS |

## Architecture summary

- **Prioritize, don't just queue** — weighted QoS queue (P0 critical → P3 low) on Redis Sorted Sets
  with aging (anti-starvation) and SLA-deadline bumps; P0 never blocked by batch.
- **Multi-tier load balancing** — GSLB (anycast/Global Accelerator), Envoy L7 (weighted RR, least
  connection, circuit breaking), and PgBouncer connection pooling sized for bursts.
- **Local strong, distributed sagas** — ACID SQL per shard; orchestrated Sagas + outbox + idempotency
  keys across services; 2PC only for short, same-region ops.
- **Distributed locking with fencing tokens** — Redis `SET NX PX` + `INCR`, with the atomic
  `UPDATE ... WHERE balance >= amount` as the hard double-spend backstop.
- **Fair tenant sharing at admission** — per-tenant quotas and token-bucket rate limits enforced at
  the mesh/edge (not the queue), so no tenant can flood P0/P1 (noisy-neighbor isolation).
