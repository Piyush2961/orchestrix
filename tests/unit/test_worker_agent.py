"""Worker loop and submitter logic against the in-memory queue and a fake executor."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence

import pytest

from orchestrix.models import ShardingStrategy, Suite, TaskResult, TaskSpec
from orchestrix.queue import InMemoryQueue, routing_tag
from orchestrix.submitter import enqueue_suite, wait_for_results
from orchestrix.worker.agent import WorkerAgent


class FakeExecutor:
    def __init__(self, delay: float = 0.0, fail_with: Exception | None = None) -> None:
        self.delay = delay
        self.fail_with = fail_with
        self.running = 0
        self.max_running = 0
        self.seen: list[str] = []

    async def execute(self, spec: TaskSpec, *, worker_id: str) -> TaskResult:
        self.running += 1
        self.max_running = max(self.max_running, self.running)
        try:
            await asyncio.sleep(self.delay)
            if self.fail_with:
                raise self.fail_with
            self.seen.append(spec.task_id)
            return TaskResult.for_spec(spec, status="passed", worker_id=worker_id)
        finally:
            self.running -= 1


def make_suite(n: int, tags: Sequence[str] = (), sharding: str = "by_task") -> Suite:
    return Suite.model_validate(
        {
            "name": "s",
            "sharding": sharding,
            "tasks": [
                {"plugin": "shell", "params": {"command": "true"}, "repeat": n, "tags": tags}
            ],
        }
    )


async def eventually(predicate: Callable[[], object], limit_s: float = 5.0) -> None:
    async with asyncio.timeout(limit_s):
        while not predicate():  # noqa: ASYNC110 - polling is fine in tests
            await asyncio.sleep(0.01)


async def run_until(
    agent: WorkerAgent, predicate: Callable[[], object], limit_s: float = 5.0
) -> None:
    task = asyncio.create_task(agent.run())
    try:
        await eventually(predicate, limit_s)
    finally:
        agent.stop()
        await task


async def test_worker_runs_publishes_and_acks_everything() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(5))
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=50)
    await run_until(agent, lambda: agent.processed == 5)

    assert len(queue.results[report.status.run_id]) == 5
    assert await queue.pending_count() == 0
    assert all(r.worker_id == "w1" for r in queue.results[report.status.run_id])


async def test_concurrency_limit_is_respected() -> None:
    queue = InMemoryQueue()
    await enqueue_suite(queue, make_suite(8))
    executor = FakeExecutor(delay=0.05)
    agent = WorkerAgent(queue, executor, concurrency=3, block_ms=50)
    await run_until(agent, lambda: agent.processed == 8)
    assert executor.max_running == 3


async def test_executor_failure_leaves_message_pending() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(1))
    agent = WorkerAgent(queue, FakeExecutor(fail_with=RuntimeError("boom")), block_ms=50)
    await run_until(agent, lambda: queue.pending, limit_s=2)
    await asyncio.sleep(0.05)
    assert await queue.pending_count() == 1
    assert queue.results[report.status.run_id] == []


async def test_stop_waits_for_in_flight_task() -> None:
    queue = InMemoryQueue()
    await enqueue_suite(queue, make_suite(1))
    executor = FakeExecutor(delay=0.3)
    agent = WorkerAgent(queue, executor, block_ms=50)
    task = asyncio.create_task(agent.run())
    await eventually(lambda: executor.running)
    agent.stop()
    await task
    assert agent.processed == 1 and await queue.pending_count() == 0


async def test_two_workers_share_the_queue() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(20))
    agents = [
        WorkerAgent(queue, FakeExecutor(delay=0.02), worker_id=w, block_ms=50) for w in ("a", "b")
    ]
    runs = [asyncio.create_task(a.run()) for a in agents]
    await asyncio.wait_for(wait_for_results(queue, report), timeout=5)
    for a in agents:
        a.stop()
    await asyncio.gather(*runs)

    by_worker = {a.worker_id: a.processed for a in agents}
    assert sum(by_worker.values()) == 20
    assert all(n > 0 for n in by_worker.values()), by_worker
    assert report.ok and report.status.passed == 20


async def test_tagged_tasks_only_reach_tagged_workers() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(3, tags=["gpu"], sharding="by_tag"))
    plain = WorkerAgent(queue, FakeExecutor(), worker_id="plain", block_ms=50)
    plain_task = asyncio.create_task(plain.run())
    await asyncio.sleep(0.2)
    assert plain.processed == 0

    gpu = WorkerAgent(queue, FakeExecutor(), worker_id="gpu", tags=["gpu"], block_ms=50)
    await run_until(gpu, lambda: gpu.processed == 3)
    plain.stop()
    await plain_task
    assert {r.worker_id for r in queue.results[report.status.run_id]} == {"gpu"}


def test_routing_tag() -> None:
    s = TaskSpec(run_id="r", plugin="shell", tags=["windows", "gpu"])
    assert routing_tag(s, ShardingStrategy.BY_TAG) == "windows"
    assert routing_tag(s, ShardingStrategy.BY_TASK) is None
    assert routing_tag(s.model_copy(update={"tags": []}), ShardingStrategy.BY_TAG) is None


async def test_wait_for_results_ignores_duplicates_and_strangers() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(2))
    a, b = report.specs
    await queue.publish_result(TaskResult.for_spec(a, status="passed", worker_id="w"))
    await queue.publish_result(TaskResult.for_spec(a, status="passed", worker_id="w"))  # dup
    stranger = TaskSpec(run_id=report.status.run_id, plugin="shell")
    await queue.publish_result(TaskResult.for_spec(stranger, status="failed", worker_id="w"))
    await queue.publish_result(TaskResult.for_spec(b, status="failed", worker_id="w"))

    seen: list[str] = []
    await wait_for_results(queue, report, on_result=lambda s, _r: seen.append(s.task_id))
    assert seen == [a.task_id, b.task_id]
    assert report.status.passed == 1 and report.status.failed == 1
    assert report.status.state == "failed" and not report.ok


def test_worker_rejects_zero_concurrency() -> None:
    with pytest.raises(ValueError):
        WorkerAgent(InMemoryQueue(), FakeExecutor(), concurrency=0)
