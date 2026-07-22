import pytest
from worker import calculate_retry_delay
from config import settings


def test_retry_delay_grows_exponentially():
    # Jitter is +-10%, so compare midpoints across a big enough gap
    # that jitter can't cause overlap between successive attempts.
    d0 = calculate_retry_delay(0)
    d1 = calculate_retry_delay(1)
    d2 = calculate_retry_delay(2)

    base = settings.BASE_RETRY_DELAY
    assert base * 2 ** 0 * 0.9 <= d0 <= base * 2 ** 0 * 1.1
    assert base * 2 ** 1 * 0.9 <= d1 <= base * 2 ** 1 * 1.1
    assert base * 2 ** 2 * 0.9 <= d2 <= base * 2 ** 2 * 1.1


def test_retry_delay_never_below_one_second():
    # Even attempt 0 with maximum negative jitter should be floored at 1.0
    for _ in range(200):
        assert calculate_retry_delay(0) >= 1.0


@pytest.mark.parametrize("attempts", [0, 1, 2, 3, 5])
def test_retry_delay_is_positive(attempts):
    assert calculate_retry_delay(attempts) > 0
