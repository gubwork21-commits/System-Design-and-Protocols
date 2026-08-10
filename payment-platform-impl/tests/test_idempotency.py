"""Idempotency middleware tests."""

from __future__ import annotations

import uuid


def _pay_body(src, dst, key):
    return {
        "idempotency_key": key,
        "source_account_id": src,
        "destination_account_id": dst,
        "amount": 50.0,
        "currency": "USD",
        "priority": 1,
    }


async def test_first_request_processed_and_cached(client, create_account, fake_redis):
    src = await create_account("idem-owner-a", balance=1000)
    dst = await create_account("idem-owner-b", balance=50)
    key = "idem-1"
    resp = await client.post("/payments", json=_pay_body(src.id, dst.id, key),
                             headers={"Idempotency-Key": key})
    assert resp.status_code == 202
    # Response should be cached in redis under the idempotency key.
    cached = await fake_redis.get(f"idem:{key}")
    assert cached is not None


async def test_second_request_returns_cached_response(client, create_account):
    src = await create_account("idem2-owner-a", balance=1000)
    dst = await create_account("idem2-owner-b", balance=50)
    key = "idem-2"
    body = _pay_body(src.id, dst.id, key)
    first = await client.post("/payments", json=body, headers={"Idempotency-Key": key})
    second = await client.post("/payments", json=body, headers={"Idempotency-Key": key})
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["transaction_id"] == second.json()["transaction_id"]
