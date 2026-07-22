import time
from datetime import datetime, timezone
import pytest


@pytest.mark.asyncio
async def test_submit_job_returns_pending(client, auth_headers):
    resp = await client.post(
        "/jobs",
        json={"payload": {"type": "noop"}, "priority": 1},
        headers=auth_headers,
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["status"] == "PENDING"
    assert body["attempts"] == 0
    assert body["payload"] == {"type": "noop"}


@pytest.mark.asyncio
async def test_get_job_by_id(client, auth_headers):
    created = await client.post(
        "/jobs", json={"payload": {"type": "noop"}}, headers=auth_headers
    )
    job_id = created.json()["id"]

    resp = await client.get(f"/jobs/{job_id}", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["id"] == job_id


@pytest.mark.asyncio
async def test_get_nonexistent_job_returns_404(client, auth_headers):
    resp = await client.get("/jobs/does-not-exist", headers=auth_headers)
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_idempotency_key_returns_same_job_on_resubmit(client, auth_headers):
    body = {"payload": {"type": "noop"}, "idempotency_key": "same-key-123"}

    first = await client.post("/jobs", json=body, headers=auth_headers)
    second = await client.post("/jobs", json=body, headers=auth_headers)

    assert first.status_code == 201
    assert second.status_code == 201
    assert first.json()["id"] == second.json()["id"]

    # Only one row should actually exist in the DB despite two submissions.
    listing = await client.get("/jobs", headers=auth_headers)
    assert listing.json()["total"] == 1


@pytest.mark.asyncio
async def test_missing_api_key_is_rejected(client):
    resp = await client.post("/jobs", json={"payload": {"type": "noop"}})
    assert resp.status_code in (401, 422)


@pytest.mark.asyncio
async def test_wrong_api_key_is_rejected(client):
    resp = await client.post(
        "/jobs",
        json={"payload": {"type": "noop"}},
        headers={"X-API-Key": "not-the-real-key"},
    )
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_cancel_pending_job(client, auth_headers):
    created = await client.post(
        "/jobs", json={"payload": {"type": "noop"}}, headers=auth_headers
    )
    job_id = created.json()["id"]

    cancel_resp = await client.delete(f"/jobs/{job_id}", headers=auth_headers)
    assert cancel_resp.status_code == 204

    fetched = await client.get(f"/jobs/{job_id}", headers=auth_headers)
    assert fetched.json()["status"] == "FAILED"
    assert fetched.json()["error"] == "Cancelled by client"


@pytest.mark.asyncio
async def test_cancel_nonexistent_job_returns_404(client, auth_headers):
    resp = await client.delete("/jobs/does-not-exist", headers=auth_headers)
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_list_jobs_filters_by_status(client, auth_headers):
    await client.post("/jobs", json={"payload": {"type": "noop"}}, headers=auth_headers)
    created = await client.post(
        "/jobs", json={"payload": {"type": "noop"}}, headers=auth_headers
    )
    await client.delete(f"/jobs/{created.json()['id']}", headers=auth_headers)

    pending = await client.get("/jobs?status=PENDING", headers=auth_headers)
    failed = await client.get("/jobs?status=FAILED", headers=auth_headers)

    assert pending.json()["total"] == 1
    assert failed.json()["total"] == 1


@pytest.mark.asyncio
async def test_dlq_is_empty_initially(client, auth_headers):
    resp = await client.get("/jobs/dlq", headers=auth_headers)
    assert resp.status_code == 200
    assert resp.json()["dead_jobs"] == []


@pytest.mark.asyncio
async def test_submitted_job_lands_in_ready_queue_when_no_run_at(client, auth_headers):
    from main import app
    import redis_client as rc

    resp = await client.post(
        "/jobs", json={"payload": {"type": "noop"}, "priority": 3}, headers=auth_headers
    )
    job_id = resp.json()["id"]

    r = app.state.redis
    assert await r.zscore(rc.QUEUE_KEY, job_id) == 3.0
    assert await r.zscore(rc.SCHEDULED_KEY, job_id) is None


@pytest.mark.asyncio
async def test_submitted_job_with_future_run_at_lands_in_scheduled_queue(client, auth_headers):
    from main import app
    import redis_client as rc

    future_ts = time.time() + 3600
    resp = await client.post(
        "/jobs",
        json={
            "payload": {"type": "noop"},
            "run_at": datetime.fromtimestamp(future_ts, tz=timezone.utc).isoformat(),
        },
        headers=auth_headers,
    )
    job_id = resp.json()["id"]

    r = app.state.redis
    assert await r.zscore(rc.QUEUE_KEY, job_id) is None
    scheduled_score = await r.zscore(rc.SCHEDULED_KEY, job_id)
    assert scheduled_score == pytest.approx(future_ts, abs=2)


@pytest.mark.asyncio
async def test_cancelling_a_scheduled_job_removes_it_from_scheduled_queue(client, auth_headers):
    from main import app
    import redis_client as rc

    future_ts = time.time() + 3600
    created = await client.post(
        "/jobs",
        json={
            "payload": {"type": "noop"},
            "run_at": datetime.fromtimestamp(future_ts, tz=timezone.utc).isoformat(),
        },
        headers=auth_headers,
    )
    job_id = created.json()["id"]

    await client.delete(f"/jobs/{job_id}", headers=auth_headers)

    r = app.state.redis
    assert await r.zscore(rc.SCHEDULED_KEY, job_id) is None


@pytest.mark.asyncio
async def test_retrying_a_job_not_in_dlq_returns_400(client, auth_headers):
    created = await client.post(
        "/jobs", json={"payload": {"type": "noop"}}, headers=auth_headers
    )
    job_id = created.json()["id"]

    resp = await client.post(f"/jobs/dlq/{job_id}/retry", headers=auth_headers)
    assert resp.status_code == 400
    assert resp.status_code == 400
