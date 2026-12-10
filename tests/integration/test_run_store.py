"""RedisRunStore against a real Redis."""

from __future__ import annotations

import pytest
from redis.asyncio import Redis

from orchestrix.controller.planner import plan_suite
from orchestrix.controller.run_tracker import TrackedRun
from orchestrix.controller.store import RedisRunStore
from orchestrix.models import TaskResult
from tests.unit.test_worker_agent import make_suite

pytestmark = pytest.mark.integration


def new_run(run_id: str, n: int = 2) -> TrackedRun:
    suite = make_suite(n)
    run = TrackedRun.create(run_id, suite, plan_suite(suite, run_id))
    run.transition("running")
    return run


async def test_save_get_recent_and_active(redis_url: str, prefix: str) -> None:
    redis = Redis.from_url(redis_url, decode_responses=True)
    store = RedisRunStore(redis, prefix=prefix, ttl_s=60)
    try:
        a, b = new_run("a"), new_run("b", 1)
        await store.save(a.record)
        await store.save(b.record)
        got = await store.get("a")
        assert got is not None and got.model_dump() == a.record.model_dump()
        assert await store.get("missing") is None
        assert [r.run_id for r in await store.recent()] == ["b", "a"]
        assert sorted(r.run_id for r in await store.active()) == ["a", "b"]

        spec = b.record.specs[0]
        b.apply(TaskResult.for_spec(spec, status="passed", worker_id="w"))
        await store.save(b.record)
        # settled, but its results aren't in long-term storage yet: still resumed on restart
        assert sorted(r.run_id for r in await store.active()) == ["a", "b"]
        b.record.archive_dirty = False  # now stored
        await store.save(b.record)
        assert [r.run_id for r in await store.active()] == ["a"]
        assert 0 < await redis.ttl(store.key("a")) <= 60

        await redis.delete(store.key("a"))  # expired
        assert [r.run_id for r in await store.recent()] == ["b"]
        assert await store.active() == []
        assert await redis.zcard(store.index_key) == 1  # pruned
    finally:
        await redis.aclose()
