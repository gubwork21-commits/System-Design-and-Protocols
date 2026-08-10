"""Payment endpoint tests."""

import uuid


def _pay_body(src, dst, amount=100, priority=1, key=None):
    return {
        "idempotency_key": key or uuid.uuid4().hex,
        "source_account_id": src,
        "destination_account_id": dst,
        "amount": amount,
        "currency": "USD",
        "priority": priority,
    }


async def test_create_payment_returns_202(client, create_account):
    src = await create_account("owner-a", balance=1000)
    dst = await create_account("owner-b", balance=50)
    key = "pay-key-1"
    resp = await client.post(
        "/payments",
        json=_pay_body(src.id, dst.id, key=key),
        headers={"Idempotency-Key": key},
    )
    assert resp.status_code == 202
    data = resp.json()
    assert data["transaction_id"]
    assert data["status"] == "queued"
    assert data["amount"] == 100.0


async def test_duplicate_idempotency_key_returns_cached_202(client, create_account):
    src = await create_account("owner-a", balance=1000)
    dst = await create_account("owner-b", balance=50)
    key = "dup-key"
    body = _pay_body(src.id, dst.id, key=key)
    first = await client.post("/payments", json=body, headers={"Idempotency-Key": key})
    second = await client.post("/payments", json=body, headers={"Idempotency-Key": key})
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["transaction_id"] == second.json()["transaction_id"]


async def test_missing_idempotency_key_returns_400(client, create_account):
    src = await create_account("owner-a", balance=1000)
    dst = await create_account("owner-b", balance=50)
    resp = await client.post("/payments", json=_pay_body(src.id, dst.id))
    assert resp.status_code == 400


async def test_insufficient_funds_returns_422(client, create_account):
    src = await create_account("owner-a", balance=10)
    dst = await create_account("owner-b", balance=50)
    key = "low-balance"
    resp = await client.post(
        "/payments",
        json=_pay_body(src.id, dst.id, amount=100, key=key),
        headers={"Idempotency-Key": key},
    )
    assert resp.status_code == 422


async def test_get_payment_returns_status(client, create_account):
    src = await create_account("owner-a", balance=1000)
    dst = await create_account("owner-b", balance=50)
    key = "get-key"
    created = await client.post(
        "/payments",
        json=_pay_body(src.id, dst.id, key=key),
        headers={"Idempotency-Key": key},
    )
    txn_id = created.json()["transaction_id"]
    resp = await client.get(f"/payments/{txn_id}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["transaction_id"] == txn_id
    assert data["status"] == "queued"


async def test_get_payment_missing_returns_404(client):
    resp = await client.get(f"/payments/{uuid.uuid4().hex}")
    assert resp.status_code == 404
