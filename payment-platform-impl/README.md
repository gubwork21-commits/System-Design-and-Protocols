# Payment Platform — Full Implementation

![CI](https://github.com/gubwork21-commits/System-Design-and-Protocols/actions/workflows/ci.yml/badge.svg)

A **production-grade, fully working** implementation of a high-volume payment platform
(50k+ TPS). This folder translates the architecture from `payment-platform-arch/` into
runnable code: a FastAPI REST API, a QoS priority worker, a Saga orchestrator, an outbox
poller, an async database layer with migrations, Redis-backed queue/locking, a k6 load
test, Grafana/Prometheus monitoring, a Helm chart with per-class autoscaling, Docker, and
CI/CD.

## Architecture summary

- **QoS priority scheduling** — P0/P1/P2/P3 weighted queue on Redis Sorted Sets, with a
  zero-dependency in-memory fallback; P0 always wins, aging prevents starvation.
- **Distributed transaction safety** — orchestrated Sagas with compensating transactions,
  an outbox for reliable events, and idempotency at both the API and worker layers.
- **Double-spend prevention** — distributed locks with fencing tokens plus the atomic
  `UPDATE ... WHERE balance >= :amount` backstop.
- **Multi-tier robustness** — per-tenant rate limiting at the edge, connection pooling, and
  class-scoped autoscaling.
- **Observable + deployable** — structured JSON logging, Grafana dashboard, Helm chart,
  Docker Compose local stack, and GitHub Actions CI/CD.

## Repository structure

```
payment-platform-impl/
├── api/            FastAPI app: accounts, payments, health routers + middleware
├── worker/         QoS consumer (P0→P3), priority scheduler, distributed locking, handlers
├── saga/           Orchestrated saga state machine + compensating steps
├── outbox/         Reliable event poller (500ms, batch 100)
├── db/             Async SQLAlchemy models + Alembic migrations (6 tables)
├── shared/         Centralised settings, structured JSON logging, exceptions
├── tests/          28 tests across API, worker, saga, outbox, idempotency, scheduler
├── load-tests/     k6 script (50k VU ramp, P0 p95 < 50ms SLA)
├── monitoring/     Prometheus scrape config + Grafana dashboard (8 panels)
├── helm/           Chart with per-class HPA (P0 min2/max20 ... P3 min1/max5)
├── docker/         4 multi-stage Dockerfiles (api, worker, saga, outbox)
├── docker-compose.yml / docker-compose.test.yml
└── .github/workflows/  ci.yml (lint+test+security) & deploy.yml (build+push to GHCR)
```

## Run the scheduler demo locally (no dependencies)

```bash
cd payment-platform-impl
python -m pytest tests/test_scheduler.py -q
```

## Run the full test suite

```bash
cd payment-platform-impl
pip install -r requirements-dev.txt
python -m pytest tests/ -v --tb=short
```

All 28 tests run with **zero external services** (in-memory SQLite + a FakeRedis).

## Run the full stack locally

```bash
cd payment-platform-impl
make run          # docker compose up --build (postgres, redis, api, worker, saga, outbox, prometheus, grafana)
```

## Deploy (Terraform + kubectl/Helm)

The cluster infrastructure lives in `../payment-platform-arch/infra/iac/terraform`
(GSLB, EKS, Redis, PostgreSQL). After applying it:

```bash
# Build & push images (or use the CD pipeline)
make build

# Install the chart
helm upgrade --install payment ./helm \
  --set image.tag=latest \
  -f ./helm/values.prod.yaml
```

## Deep-dive documents (architecture)

| Document | Read for |
|---|---|
| `../payment-platform-arch/ARCH_DESIGN.md` | Full system flow and requirements |
| `../payment-platform-arch/docs/scheduling.md` | Priority score math and fallback |
| `../payment-platform-arch/docs/data_consistency.md` | Saga/2PC/Outbox + fencing tokens |
| `../payment-platform-arch/docs/capacity_model.md` | Sizing to 50k TPS |

## Monitoring & load testing

```bash
make load-test   # k6 run load-tests/k6_payment_load.js  (needs k6 installed)
# Grafana: http://localhost:3000 (admin/admin) — dashboard "Payment Platform"
# Prometheus: http://localhost:9090
```
