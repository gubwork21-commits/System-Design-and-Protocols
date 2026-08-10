# Shared libraries

Common utilities, types, and constants reused by the **API** and **worker** services (and
potentially future services). Keeping them here avoids duplication and keeps the priority queue,
locking, and idempotency semantics consistent across tiers.

## Intended contents

| Concern | Purpose |
|---|---|
| `idempotency` | Idempotency-key hashing, dedupe lookup helpers, `Idempotency-Key` header handling |
| `retry` | Bounded retry with exponential backoff + jitter (used by saga steps & gateway calls) |
| `quota` | Token-bucket rate limiter + per-tenant TPS quota client (Redis-backed) |
| `eventing` | Outbox publisher + Kafka producer/consumer wrappers |
| `types.py` | Shared dataclasses/typing (Task, priority enums, config) shared across tiers |

## Import pattern

Modules here are imported as plain Python packages relative to the repo root. From either the
`api` or `worker` service:

```python
# From services/worker/worker.py or services/api/...:
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))  # repo root
from shared.types import Priority          # shared constants
from shared.retry import with_backoff      # shared retry helper
```

> This directory currently holds only this README; modules are added as the services are built
> out. The `worker` service already keeps its queue/lock logic self-contained in
> `services/worker/` for zero-dependency local execution.
