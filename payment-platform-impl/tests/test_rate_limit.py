"""Per-tenant rate-limiting middleware tests."""

from __future__ import annotations

from api.main import app


async def test_rate_limit_returns_429_with_retry_after(client):
    app.state.rate_limits = {"default": 3}
    for _ in range(3):
        resp = await client.get("/does-not-exist", headers={"X-Tenant-ID": "default"})
        assert resp.status_code == 404  # under the limit, routed normally
    resp = await client.get("/does-not-exist", headers={"X-Tenant-ID": "default"})
    assert resp.status_code == 429
    assert resp.headers.get("retry-after") is not None


async def test_premium_tenant_gets_higher_limit(client):
    app.state.rate_limits = {"premium": 5}
    for _ in range(5):
        resp = await client.get("/nope", headers={"X-Tenant-ID": "premium"})
        assert resp.status_code == 404
    resp = await client.get("/nope", headers={"X-Tenant-ID": "premium"})
    assert resp.status_code == 429
