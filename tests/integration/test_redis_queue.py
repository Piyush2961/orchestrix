from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.redis_streams import RedisStreamsQueue

pytestmark = pytest.mark.integration


def spec(**kw: object) -> TaskSpec:
    return TaskSpec.model_validate({"run_id": "run1", "plugin": "shell", **kw})


async def test_roundtrip_stays_pending_until_ack(queue: RedisStreamsQueue) -> None:
    s = spec(params={"command": "true"})
    await queue.enqueue(s)

    [d] = await queue.receive("w1", block_ms=100)
    assert d.spec == s
    assert await queue.pending_count() == 1

    await queue.ack(d)
    assert await queue.pending_count() == 0
    assert await queue.receive("w1", block_ms=50) == []


async def test_each_message_goes_to_exactly_one_consumer(queue: RedisStreamsQueue) -> None:
    await queue.setup()
    specs = [spec() for _ in range(10)]
    for s in specs:
        await queue.enqueue(s)

    got: dict[str, list[str]] = {"w1": [], "w2": []}
    for _ in range(5):
        for w in got:
            for d in await queue.receive(w, block_ms=50):
                got[w].append(d.spec.task_id)
    assert len(got["w1"]) == len(got["w2"]) == 5
    assert sorted(got["w1"] + got["w2"]) == sorted(s.task_id for s in specs)


async def test_tasks_enqueued_before_workers_start_are_delivered(
    queue: RedisStreamsQueue,
) -> None:
    s = spec()
    await queue.enqueue(s)  # no group/worker exists yet beyond enqueue's own setup
    [d] = await queue.receive("late-worker", block_ms=100)
    assert d.spec.task_id == s.task_id


async def test_tag_routing(queue: RedisStreamsQueue) -> None:
    await queue.setup(["gpu"])
    tagged = spec(tags=["gpu"])
    await queue.enqueue(tagged, tag="gpu")

    assert await queue.receive("plain", block_ms=50) == []
    [d] = await queue.receive("gpu-worker", ["gpu"], block_ms=100)
    assert d.spec.task_id == tagged.task_id
    assert d.stream == queue.task_stream("gpu")


async def test_unparseable_message_goes_to_dead_letter(queue: RedisStreamsQueue) -> None:
    await queue.setup()
    await queue.redis.xadd(queue.task_stream(), {"spec": "{not json"})
    good = spec()
    await queue.enqueue(good)

    deliveries = await queue.receive("w1", count=10, block_ms=100)
    assert [d.spec.task_id for d in deliveries] == [good.task_id]
    dead: Any = await queue.redis.xrange(queue.dead_stream)
    assert len(dead) == 1
    entry = json.loads(dead[0][1]["entry"])
    assert entry["payload"] == "{not json"
    assert await queue.pending_count() == 1  # only the good one; the bad one was acked


async def test_results_stream_with_cursor(queue: RedisStreamsQueue) -> None:
    a, b = spec(), spec()
    await queue.publish_result(TaskResult.for_spec(a, status="passed", worker_id="w"))
    results, cursor = await queue.read_results("run1", block_ms=100)
    assert [r.task_id for r in results] == [a.task_id]

    await queue.publish_result(TaskResult.for_spec(b, status="failed", worker_id="w"))
    results, cursor = await queue.read_results("run1", cursor, block_ms=100)
    assert [r.task_id for r in results] == [b.task_id]
    assert (await queue.read_results("run1", cursor, block_ms=50))[0] == []
    assert await queue.redis.ttl(queue.results_stream("run1")) > 0


# --------------------------------------------------------------------------- Phase 4


async def test_retry_later_acks_and_promotes_when_due(queue: RedisStreamsQueue) -> None:
    s = spec()
    await queue.enqueue(s)
    [d] = await queue.receive("w1", block_ms=100)

    await queue.retry_later(d, s.next_attempt(), delay_s=0)
    await queue.retry_later(d, s.next_attempt(), delay_s=0)  # duplicate run: still one retry
    assert await queue.pending_count() == 0  # failed attempt acked atomically
    assert await queue.promote_due() == 1
    assert await queue.promote_due() == 0

    [again] = await queue.receive("w2", block_ms=100)
    assert again.spec.task_id == s.task_id and again.spec.attempt == 1


async def test_retry_is_held_until_its_delay_passes(queue: RedisStreamsQueue) -> None:
    s = spec()
    await queue.enqueue(s)
    [d] = await queue.receive("w1", block_ms=100)
    await queue.retry_later(d, s.next_attempt(), delay_s=0.3)
    assert await queue.promote_due() == 0
    await asyncio.sleep(0.4)
    assert await queue.promote_due() == 1


async def test_retry_goes_back_to_its_tag_stream(queue: RedisStreamsQueue) -> None:
    s = spec(tags=["gpu"])
    await queue.enqueue(s, tag="gpu")
    [d] = await queue.receive("w1", ["gpu"], block_ms=100)
    await queue.retry_later(d, s.next_attempt(), delay_s=0)
    await queue.promote_due()
    assert await queue.receive("plain", block_ms=50) == []
    [again] = await queue.receive("w1", ["gpu"], block_ms=100)
    assert again.stream == queue.task_stream("gpu")


async def test_reclaim_takes_over_lapsed_lease(queue: RedisStreamsQueue) -> None:
    s = spec()
    await queue.enqueue(s)
    [d] = await queue.receive("dead", block_ms=100)
    assert await queue.reclaim("w2", min_idle_s=5) == []  # not idle long enough

    await asyncio.sleep(0.15)
    [taken] = await queue.reclaim("w2", min_idle_s=0.1)
    assert taken.message_id == d.message_id and taken.spec == s
    assert taken.deliveries == 2
    assert await queue.renew("dead", [d]) == [d]  # the old owner learns it lost it


async def test_renew_keeps_lease_alive(queue: RedisStreamsQueue) -> None:
    await queue.enqueue(spec())
    [d] = await queue.receive("w1", block_ms=100)
    for _ in range(3):
        await asyncio.sleep(0.1)
        assert await queue.renew("w1", [d]) == []
    assert await queue.reclaim("w2", min_idle_s=0.15) == []  # idle reset by renewals
    await asyncio.sleep(0.2)
    assert len(await queue.reclaim("w2", min_idle_s=0.15)) == 1


async def test_dead_letter_acks(queue: RedisStreamsQueue) -> None:
    await queue.enqueue(spec())
    [d] = await queue.receive("w1", block_ms=100)
    await queue.dead_letter(d, "poison")
    assert await queue.pending_count() == 0
    entries: Any = await queue.redis.xrange(queue.dead_stream)
    [(_id, fields)] = entries
    assert json.loads(fields["entry"])["error"] == "poison"


async def test_heartbeats_expire(queue: RedisStreamsQueue) -> None:
    await queue.heartbeat("w1", ttl_s=0.2)
    await queue.heartbeat("w2", ttl_s=10)
    assert await queue.live_workers() == ["w1", "w2"]
    await asyncio.sleep(0.3)
    assert await queue.live_workers() == ["w2"]
    await queue.clear_heartbeat("w2")
    assert await queue.live_workers() == []
