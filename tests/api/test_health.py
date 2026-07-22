import pytest


@pytest.mark.asyncio
async def test_health_live_always_returns_ok(client):
    resp = await client.get("/health/live")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.asyncio
async def test_health_ready_reports_dependencies_when_healthy(client):
    resp = await client.get("/health/ready")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["checks"]["redis"] is True
    assert body["checks"]["postgres"] is True
    assert "workers_online" in body["checks"]


@pytest.mark.asyncio
async def test_health_alias_matches_health_ready(client):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["checks"]["redis"] is True


@pytest.mark.asyncio
async def test_health_ready_returns_503_when_redis_down(client):
    from main import app

    class _BrokenRedis:
        async def ping(self):
            raise ConnectionError("simulated redis outage")

        async def keys(self, pattern):
            raise ConnectionError("simulated redis outage")

    app.state.redis = _BrokenRedis()

    resp = await client.get("/health/ready")
    assert resp.status_code == 503
    assert resp.json()["status"] == "degraded"
    assert resp.json()["checks"]["redis"] is False
