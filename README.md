# System-Design-and-Protocols

---

## Payment Platform Architecture (50k+ TPS)

Production-grade backend for high-volume payment processing.
Handles 50k+ TPS with priority scheduling, load balancing,
and distributed transaction safety.

Features:
- QoS priority scheduler (Redis Sorted Sets + MemoryBackend)
- Distributed locking with fencing tokens
- Saga + Outbox consistency model
- Envoy + Istio service mesh
- Terraform IaC: GSLB, EKS, Redis, PostgreSQL
- CI: 17/17 tests on Python 3.10 / 3.11 / 3.12

See full project: [payment-platform-arch/](./payment-platform-arch)
