"""Account endpoint tests."""


async def test_post_account_returns_201(client):
    resp = await client.post("/accounts", json={
        "owner_id": "owner-1",
        "currency": "USD",
        "initial_balance": 250.00,
    })
    assert resp.status_code == 201
    data = resp.json()
    assert data["owner_id"] == "owner-1"
    assert data["balance"] == 250.0
    assert data["currency"] == "USD"
    assert data["status"] == "active"
    assert data["id"]


async def test_get_account_returns_200(client, create_account):
    acct = await create_account("owner-2", balance=100)
    resp = await client.get(f"/accounts/{acct.id}")
    assert resp.status_code == 200
    assert resp.json()["id"] == acct.id


async def test_get_account_invalid_returns_404(client):
    resp = await client.get("/accounts/does-not-exist")
    assert resp.status_code == 404
