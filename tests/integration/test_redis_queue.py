from __future__ import annotations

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
