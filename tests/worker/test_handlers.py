import pytest
from handlers import dispatch, HANDLERS


@pytest.mark.asyncio
async def test_dispatch_noop():
    result = await dispatch({"type": "noop"})
    assert result == {"status": "noop"}


@pytest.mark.asyncio
async def test_dispatch_send_email_returns_message_id():
    result = await dispatch({"type": "send_email", "to": "a@b.com", "subject": "hi"})
    assert result["to"] == "a@b.com"
    assert "message_id" in result


@pytest.mark.asyncio
async def test_dispatch_missing_type_raises():
    with pytest.raises(ValueError, match="missing required field"):
        await dispatch({})


@pytest.mark.asyncio
async def test_dispatch_unknown_type_raises():
    with pytest.raises(ValueError, match="Unknown job type"):
        await dispatch({"type": "not_a_real_type"})


@pytest.mark.asyncio
async def test_flaky_job_always_fails_at_fail_rate_1():
    with pytest.raises(ValueError):
        await dispatch({"type": "flaky_job", "fail_rate": 1.0})


@pytest.mark.asyncio
async def test_flaky_job_never_fails_at_fail_rate_0():
    result = await dispatch({"type": "flaky_job", "fail_rate": 0.0})
    assert result["result"] == "success after potential retries"


def _make_test_image_base64(width=800, height=600, fmt="PNG") -> str:
    """Generates a small in-memory test image so this test suite never
    needs network access."""
    import base64
    import io
    from PIL import Image

    img = Image.new("RGB", (width, height), color=(120, 180, 200))
    buf = io.BytesIO()
    img.save(buf, format=fmt)
    return base64.b64encode(buf.getvalue()).decode("ascii")


@pytest.mark.asyncio
async def test_resize_image_actually_shrinks_dimensions():
    payload = {
        "type": "resize_image",
        "image_base64": _make_test_image_base64(800, 600),
        "width": 100,
        "height": 100,
    }
    result = await dispatch(payload)

    # Pillow's thumbnail() preserves aspect ratio and fits within the box.
    assert result["width"] <= 100
    assert result["height"] <= 100
    assert result["width"] > 0 and result["height"] > 0
    assert "image_base64" in result


@pytest.mark.asyncio
async def test_resize_image_output_is_a_valid_smaller_image():
    import base64
    import io
    from PIL import Image

    original_b64 = _make_test_image_base64(800, 600)
    result = await dispatch(
        {"type": "resize_image", "image_base64": original_b64, "width": 50, "height": 50}
    )

    resized_bytes = base64.b64decode(result["image_base64"])
    assert len(resized_bytes) < len(base64.b64decode(original_b64))

    # Decodable as a real image, not just smaller bytes.
    with Image.open(io.BytesIO(resized_bytes)) as img:
        assert img.size[0] <= 50
        assert img.size[1] <= 50


@pytest.mark.asyncio
async def test_resize_image_requires_a_source():
    with pytest.raises(ValueError, match="requires 'image_base64' or 'image_url'"):
        await dispatch({"type": "resize_image", "width": 100, "height": 100})


def test_all_registered_handlers_are_callable():
    assert len(HANDLERS) == 5
    for handler in HANDLERS.values():
        assert callable(handler)
