"""
Job handlers registry.

To add a new job type:
  1. Write an async function that accepts the payload dict and returns a result dict.
  2. Register it in HANDLERS with a string key.
  3. Submit jobs with { "type": "<your_key>", ...other fields }
"""
import asyncio
import base64
import io
import random
import logging

from PIL import Image
import httpx

logger = logging.getLogger(__name__)


async def handle_send_email(payload: dict) -> dict:
    """Simulate sending an email."""
    to = payload.get("to", "unknown@example.com")
    subject = payload.get("subject", "(no subject)")
    await asyncio.sleep(0.2)  # simulate network call
    logger.info(f"Email sent to {to}: {subject}")
    return {"message_id": f"msg_{random.randint(10000, 99999)}", "to": to}


async def handle_resize_image(payload: dict) -> dict:
    """Actually resizes an image with Pillow — the one real (non-simulated)
    workload in this queue, so a demo shows genuine CPU-bound work being
    distributed across workers rather than just asyncio.sleep().

    Accepts either:
      - image_base64: a base64-encoded image (self-contained, no network —
        this is what tests use, so CI doesn't depend on internet access)
      - image_url: a URL to fetch the image from
    """
    width = int(payload.get("width", 200))
    height = int(payload.get("height", 200))

    if payload.get("image_base64"):
        raw = base64.b64decode(payload["image_base64"])
    elif payload.get("image_url"):
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            resp = await client.get(payload["image_url"])
            resp.raise_for_status()
            raw = resp.content
    else:
        raise ValueError("resize_image requires 'image_base64' or 'image_url'")

    def _resize(raw_bytes: bytes) -> tuple[bytes, str, tuple[int, int]]:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            original_format = img.format or "PNG"
            img = img.convert("RGB") if original_format == "JPEG" else img
            img.thumbnail((width, height))
            out = io.BytesIO()
            img.save(out, format=original_format)
            return out.getvalue(), original_format, img.size

    # Pillow is CPU-bound and synchronous — run it off the event loop so it
    # doesn't block other jobs' async I/O on this worker.
    resized_bytes, fmt, final_size = await asyncio.to_thread(_resize, raw)

    logger.info(f"Resized image to {final_size[0]}x{final_size[1]} ({fmt})")
    return {
        "width": final_size[0],
        "height": final_size[1],
        "format": fmt,
        "size_bytes": len(resized_bytes),
        "image_base64": base64.b64encode(resized_bytes).decode("ascii"),
    }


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
