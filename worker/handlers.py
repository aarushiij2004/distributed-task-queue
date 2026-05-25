"""
Job handlers registry.

To add a new job type:
  1. Write an async function that accepts the payload dict and returns a result dict.
  2. Register it in HANDLERS with a string key.
  3. Submit jobs with { "type": "<your_key>", ...other fields }
"""
import asyncio
import random
import logging

logger = logging.getLogger(__name__)


async def handle_send_email(payload: dict) -> dict:
    """Simulate sending an email."""
    to = payload.get("to", "unknown@example.com")
    subject = payload.get("subject", "(no subject)")
    await asyncio.sleep(0.2)  # simulate network call
    logger.info(f"Email sent to {to}: {subject}")
    return {"message_id": f"msg_{random.randint(10000, 99999)}", "to": to}


async def handle_resize_image(payload: dict) -> dict:
    """Simulate image resizing."""
    url = payload.get("url", "")
    width = payload.get("width", 800)
    height = payload.get("height", 600)
    await asyncio.sleep(0.5)  # simulate CPU work
    logger.info(f"Resized image {url} to {width}x{height}")
    return {"output_url": f"https://cdn.example.com/resized/{random.randint(1000,9999)}.jpg"}


async def handle_generate_report(payload: dict) -> dict:
    """Simulate report generation (slow job)."""
    report_type = payload.get("report_type", "summary")
    await asyncio.sleep(1.0)
    return {"report_url": f"https://reports.example.com/{report_type}_{random.randint(1000,9999)}.pdf"}


async def handle_flaky_job(payload: dict) -> dict:
    """A job that fails randomly — useful for testing retry logic."""
    fail_rate = payload.get("fail_rate", 0.7)
    if random.random() < fail_rate:
        raise ValueError(f"Flaky job failed (fail_rate={fail_rate})")
    return {"result": "success after potential retries"}


async def handle_noop(payload: dict) -> dict:
    """Does nothing. Useful for load testing."""
    await asyncio.sleep(0.01)
    return {"status": "noop"}


# Registry: maps job type string -> handler function
HANDLERS: dict = {
    "send_email": handle_send_email,
    "resize_image": handle_resize_image,
    "generate_report": handle_generate_report,
    "flaky_job": handle_flaky_job,
    "noop": handle_noop,
}


async def dispatch(payload: dict) -> dict:
    job_type = payload.get("type")
    if not job_type:
        raise ValueError("Job payload missing required field: 'type'")
    handler = HANDLERS.get(job_type)
    if not handler:
        raise ValueError(f"Unknown job type: '{job_type}'. Available: {list(HANDLERS.keys())}")
    return await handler(payload)
