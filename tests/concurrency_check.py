"""
Concurrency check for the idempotency-key race condition.

This fires N simultaneous POST /jobs requests with the SAME idempotency_key
at a REAL running API (backed by real Postgres, real Redis) and asserts
they all resolve to the same job id. This can't be meaningfully proven
against SQLite in the sandboxed test suite (SQLite serializes writes on a
single connection, which hides the race) — it needs a real Postgres
instance to actually exercise concurrent transactions.

Usage (with `docker compose up` already running):
    pip install httpx
    python tests/concurrency_check.py
"""
import asyncio
import sys
import httpx

BASE_URL = "http://localhost:8000"
API_KEY = "dev-secret-key"
CONCURRENCY = 20


async def submit(client: httpx.AsyncClient, key: str) -> str:
    resp = await client.post(
        "/jobs",
        json={"payload": {"type": "noop"}, "idempotency_key": key},
        headers={"X-API-Key": API_KEY},
    )
    resp.raise_for_status()
    return resp.json()["id"]


async def main() -> None:
    key = "concurrency-check-key"
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10.0) as client:
        job_ids = await asyncio.gather(*[submit(client, key) for _ in range(CONCURRENCY)])

    unique_ids = set(job_ids)
    print(f"Fired {CONCURRENCY} concurrent requests with the same idempotency_key.")
    print(f"Unique job ids returned: {len(unique_ids)} -> {unique_ids}")

    if len(unique_ids) == 1:
        print("PASS: all requests resolved to the same job — idempotency race handled correctly.")
        sys.exit(0)
    else:
        print("FAIL: more than one job id was created for the same idempotency_key.")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
