import asyncio
import pytest
import redis_client as rc


@pytest.mark.asyncio
async def test_dequeue_returns_none_on_empty_queue(fake_redis):
    assert await rc.dequeue(fake_redis) is None


@pytest.mark.asyncio
async def test_priority_job_is_dequeued_before_lower_priority(fake_redis):
    # Priority score model: 1 = highest priority, 10 = lowest.
    await fake_redis.zadd(rc.QUEUE_KEY, {"low-priority-job": 9})
    await fake_redis.zadd(rc.QUEUE_KEY, {"high-priority-job": 1})

    first = await rc.dequeue(fake_redis)
    assert first == "high-priority-job"

    second = await rc.dequeue(fake_redis)
    assert second == "low-priority-job"


@pytest.mark.asyncio
async def test_delayed_retry_job_not_dequeued_before_its_time(fake_redis):
    # enqueue_retry schedules ~5s in the future, well past the priority
    # score range (1-10), so it must not come back immediately.
    await rc.enqueue_retry(fake_redis, "delayed-job", delay=5.0)
    assert await rc.dequeue(fake_redis) is None


@pytest.mark.asyncio
async def test_retry_job_is_dequeuable_after_promotion_once_due(fake_redis):
    await rc.enqueue_retry(fake_redis, "delayed-job", delay=-1.0)  # already due
    assert await rc.dequeue(fake_redis) is None  # not promoted yet, so not ready

    due = await rc.get_due_scheduled_jobs(fake_redis)
    assert due == ["delayed-job"]

    promoted = await rc.promote_job(fake_redis, "delayed-job", priority=5.0)
    assert promoted is True
    assert await rc.dequeue(fake_redis) == "delayed-job"


@pytest.mark.asyncio
async def test_get_due_scheduled_jobs_excludes_not_yet_due(fake_redis):
    await rc.enqueue_retry(fake_redis, "future-job", delay=300.0)
    due = await rc.get_due_scheduled_jobs(fake_redis)
    assert due == []


@pytest.mark.asyncio
async def test_promote_job_only_succeeds_once_under_a_race(fake_redis):
    await rc.enqueue_retry(fake_redis, "delayed-job", delay=-1.0)

    results = await asyncio.gather(
        rc.promote_job(fake_redis, "delayed-job", priority=5.0),
        rc.promote_job(fake_redis, "delayed-job", priority=5.0),
    )
    # Only one promoter should have actually performed the move.
    assert sorted(results) == [False, True]
    # And it should only appear once in the ready queue, not duplicated.
    depth = await fake_redis.zcard(rc.QUEUE_KEY)
    assert depth == 1


@pytest.mark.asyncio
async def test_due_delayed_job_no_longer_starved_by_fresh_low_priority_job(fake_redis):
    """This is the starvation bug from the review: a due delayed/retry job
    used to have a huge timestamp score, so it always lost to ANY fresh
    priority job, even priority 10 (lowest). Once promoted, its score
    becomes its actual priority, so it competes fairly."""
    await rc.enqueue_retry(fake_redis, "overdue-retry-job", delay=-5.0)
    await rc.promote_job(fake_redis, "overdue-retry-job", priority=1.0)  # was high priority

    await fake_redis.zadd(rc.QUEUE_KEY, {"fresh-low-priority-job": 10})

    first = await rc.dequeue(fake_redis)
    assert first == "overdue-retry-job"  # priority 1 correctly beats priority 10


@pytest.mark.asyncio
async def test_lock_prevents_second_acquire(fake_redis):
    got_first = await rc.acquire_lock(fake_redis, "job-1", "worker-a", ttl=30)
    got_second = await rc.acquire_lock(fake_redis, "job-1", "worker-b", ttl=30)

    assert got_first is True
    assert got_second is False


@pytest.mark.asyncio
async def test_lock_released_can_be_reacquired(fake_redis):
    await rc.acquire_lock(fake_redis, "job-1", "worker-a", ttl=30)
    await rc.release_lock(fake_redis, "job-1", "worker-a")

    got_after_release = await rc.acquire_lock(fake_redis, "job-1", "worker-b", ttl=30)
    assert got_after_release is True


@pytest.mark.asyncio
async def test_release_lock_cannot_delete_another_workers_lock(fake_redis):
    # worker-a's lock expired (or it thinks it still owns it) and worker-b
    # has since legitimately claimed the job. worker-a must NOT be able to
    # delete worker-b's active lock.
    await rc.acquire_lock(fake_redis, "job-1", "worker-b", ttl=30)

    released = await rc.release_lock(fake_redis, "job-1", "worker-a")

    assert released is False
    still_held = await rc.acquire_lock(fake_redis, "job-1", "worker-c", ttl=30)
    assert still_held is False  # worker-b's lock is still intact


@pytest.mark.asyncio
async def test_release_lock_returns_true_for_actual_owner(fake_redis):
    await rc.acquire_lock(fake_redis, "job-1", "worker-a", ttl=30)
    released = await rc.release_lock(fake_redis, "job-1", "worker-a")
    assert released is True


@pytest.mark.asyncio
async def test_dlq_add_and_remove(fake_redis):
    await rc.enqueue_dlq(fake_redis, "dead-job-1")
    depth_before = await fake_redis.zcard(rc.DLQ_KEY)
    assert depth_before == 1

    await fake_redis.zrem(rc.DLQ_KEY, "dead-job-1")
    depth_after = await fake_redis.zcard(rc.DLQ_KEY)
    assert depth_after == 0


@pytest.mark.asyncio
async def test_renew_lock_extends_ttl_for_actual_owner(fake_redis):
    await rc.acquire_lock(fake_redis, "job-1", "worker-a", ttl=5)
    renewed = await rc.renew_lock(fake_redis, "job-1", "worker-a", ttl=60)
    assert renewed is True
    ttl = await fake_redis.ttl("lock:job:job-1")
    assert ttl > 5  # actually extended, not left at the original short TTL


@pytest.mark.asyncio
async def test_renew_lock_fails_for_non_owner(fake_redis):
    await rc.acquire_lock(fake_redis, "job-1", "worker-a", ttl=30)
    renewed = await rc.renew_lock(fake_redis, "job-1", "worker-b", ttl=30)
    assert renewed is False


@pytest.mark.asyncio
async def test_renew_claim_pushes_expiry_further_out(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis, visibility_timeout=1.0)  # will go stale almost immediately

    await rc.renew_claim(fake_redis, "job-1", visibility_timeout=300.0)

    stale = await rc.get_stale_claims(fake_redis)
    assert stale == []  # renewal kept it from being flagged as orphaned


@pytest.mark.asyncio
async def test_renew_claim_does_not_recreate_a_cleared_claim(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis)
    await rc.mark_claim_done(fake_redis, "job-1")

    await rc.renew_claim(fake_redis, "job-1", visibility_timeout=300.0)

    score = await fake_redis.zscore(rc.PROCESSING_KEY, "job-1")
    assert score is None  # XX=True means it must not resurrect a cleared claim
    results = await asyncio.gather(
        rc.acquire_lock(fake_redis, "race-job", "worker-a"),
        rc.acquire_lock(fake_redis, "race-job", "worker-b"),
    )
    assert sorted(results) == [False, True]


@pytest.mark.asyncio
async def test_dequeue_records_a_processing_claim(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})

    popped = await rc.dequeue(fake_redis, visibility_timeout=60.0)

    assert popped == "job-1"
    claimed = await fake_redis.zscore(rc.PROCESSING_KEY, "job-1")
    assert claimed is not None  # claim was recorded


@pytest.mark.asyncio
async def test_mark_claim_done_clears_the_claim(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis)

    await rc.mark_claim_done(fake_redis, "job-1")

    claimed = await fake_redis.zscore(rc.PROCESSING_KEY, "job-1")
    assert claimed is None


@pytest.mark.asyncio
async def test_get_stale_claims_ignores_claims_still_within_visibility_window(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis, visibility_timeout=60.0)  # claim expires far in the future

    stale = await rc.get_stale_claims(fake_redis)

    assert stale == []


@pytest.mark.asyncio
async def test_get_stale_claims_finds_expired_claim(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis, visibility_timeout=-1.0)  # already "expired"

    stale = await rc.get_stale_claims(fake_redis)

    assert stale == ["job-1"]


@pytest.mark.asyncio
async def test_requeue_stale_job_puts_it_back_on_the_ready_queue(fake_redis):
    await fake_redis.zadd(rc.QUEUE_KEY, {"job-1": 1})
    await rc.dequeue(fake_redis, visibility_timeout=-1.0)

    await rc.requeue_stale_job(fake_redis, "job-1", priority=1.0)

    # It's dequeuable again...
    assert await rc.dequeue(fake_redis) == "job-1"
    # ...and no longer tracked as a stale claim.
    stale = await rc.get_stale_claims(fake_redis)
    assert stale == []
