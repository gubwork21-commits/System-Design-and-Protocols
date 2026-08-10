# API / Authorization Services

**Stateless edge services** — horizontally scalable, no transaction state in memory. They sit
behind the Envoy/NGINX edge LB and the Istio service mesh and in front of the priority queue.

## Purpose

The API layer is the **first application-tier entry point** for every payment request. It is
responsible for authentication/authorization, request validation, enrichment, idempotency
enforcement, and admission quota integration — **before** any work is enqueued onto the priority
queue.

## Idempotency key enforcement

- **Header:** every money-moving endpoint requires an `Idempotency-Key` header (UUID or client
  opaque string, 1–255 chars).
- **Validation:** a missing, empty, or malformed key returns `400 Bad Request` and the request is
  never enqueued.
- **Rejection:** the intent row is persisted under `(tenant_id, idempotency_key)` with a UNIQUE
  constraint (see `infra/schemas/payments.sql`). A duplicate key for an in-flight/pending intent is
  rejected at admission and also refused by the queue backend (`enqueue()` returns `False`), so
  retries never double-charge.

## Rate limiting and admission quota integration

Per-tenant quotas are enforced by the **Istio service mesh at the admission layer** (see
`infra/service-mesh/istio/quota-policy.yaml`) — a `QuotaSpec` maps `x-merchant-id` to a token
budget (standard 1000 req/min, premium 10000 req/min), bound via `QuotaSpecBinding`, and an
`EnvoyFilter` rejects over-quota traffic with `429` **before** it reaches this service or the
queue. This prevents a noisy neighbor from flooding the P0/P1 priority queues.

## Contract

```
POST /v1/charges
  headers: Authorization, Idempotency-Key, x-merchant-id
  body: { amount_cents, currency, account_id, method: {type, token} }
  201 -> { transaction_id, status, priority }
```

## Related

- Edge/LB config: `infra/load-balancer/`
- Mesh policies (retries, quotas): `infra/service-mesh/istio/`
- Consistency & idempotency: `docs/data_consistency.md`
