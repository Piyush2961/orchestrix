"""Worker loop and submitter logic against the in-memory queue and a fake executor."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence

import pytest

from orchestrix.models import Suite, TaskResult, TaskSpec
from orchestrix.queue import InMemoryQueue
from orchestrix.submitter import enqueue_suite, wait_for_results
from orchestrix.worker.agent import WorkerAgent
from orchestrix.worker.retry import RetryPolicy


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


async def test_tasks_of_cancelled_runs_are_skipped_not_run() -> None:
    queue = InMemoryQueue()
    executor = FakeExecutor()
    report = await enqueue_suite(queue, make_suite(3))
    await queue.cancel_run(report.status.run_id)
    agent = WorkerAgent(queue, executor, worker_id="w", block_ms=50)
    await run_until(agent, lambda: agent.processed == 3)
    results = queue.results[report.status.run_id]
    assert [r.status for r in results] == ["skipped"] * 3
    assert all(r.final and r.error == "run cancelled" for r in results)
    assert executor.max_running == 0
    assert queue.pending == {}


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


# --------------------------------------------------------------------------- Phase 4


class ScriptedExecutor:
    """Returns the given statuses in order, per task, then ``passed``."""

    def __init__(self, *statuses: str, delay: float = 0.0) -> None:
        self.statuses = statuses
        self.delay = delay
        self.calls: list[tuple[str, int]] = []
        self.running = 0

    async def execute(self, spec: TaskSpec, *, worker_id: str) -> TaskResult:
        self.running += 1
        try:
            await asyncio.sleep(self.delay)
        finally:
            self.running -= 1
        n = sum(1 for tid, _ in self.calls if tid == spec.task_id)
        self.calls.append((spec.task_id, spec.attempt))
        status = self.statuses[n] if n < len(self.statuses) else "passed"
        return TaskResult.for_spec(spec, status=status, worker_id=worker_id)  # type: ignore[arg-type]


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def fast_agent(queue: InMemoryQueue, executor: object, **kw: object) -> WorkerAgent:
    opts: dict[str, object] = {
        "worker_id": "w1",
        "block_ms": 20,
        "retry": RetryPolicy.none(),
        "heartbeat_interval_s": 0.02,
        "reclaim_grace_s": 10,
        "reclaim_interval_s": 0.02,
        "retry_poll_s": 0.01,
    }
    opts.update(kw)
    return WorkerAgent(queue, executor, **opts)  # type: ignore[arg-type]


def suite_with(n: int = 1, max_retries: int = 2) -> Suite:
    return Suite.model_validate(
        {
            "name": "s",
            "defaults": {"max_retries": max_retries},
            "tasks": [{"plugin": "shell", "params": {"command": "true"}, "repeat": n}],
        }
    )


class TestRetries:
    async def test_error_is_retried_until_it_passes(self) -> None:
        queue = InMemoryQueue()
        report = await enqueue_suite(queue, suite_with(max_retries=2))
        executor = ScriptedExecutor("error", "timeout")
        agent = fast_agent(queue, executor)
        attempts: list[tuple[int, str]] = []
        run = asyncio.create_task(agent.run())
        await asyncio.wait_for(
            wait_for_results(
                queue, report, on_attempt=lambda _s, r: attempts.append((r.attempt, r.status))
            ),
            timeout=5,
        )
        agent.stop()
        await run

        (spec,) = report.specs
        assert [a for _, a in executor.calls] == [0, 1, 2]
        assert attempts == [(0, "error"), (1, "timeout")]
        assert report.results[spec.task_id].status == "passed"
        assert report.attempts[spec.task_id] == 3
        assert agent.retries_scheduled == 2
        assert await queue.pending_count() == 0 and not queue.delayed

    async def test_retries_run_out(self) -> None:
        queue = InMemoryQueue()
        report = await enqueue_suite(queue, suite_with(max_retries=1))
        agent = fast_agent(queue, ScriptedExecutor("error", "error", "error"))
        run = asyncio.create_task(agent.run())
        await asyncio.wait_for(wait_for_results(queue, report), timeout=5)
        agent.stop()
        await run

        published = queue.results[report.status.run_id]
        assert [(r.attempt, r.final) for r in published] == [(0, False), (1, True)]
        assert report.status.errored == 1 and not report.ok

    async def test_real_failures_are_not_retried(self) -> None:
        queue = InMemoryQueue()
        report = await enqueue_suite(queue, suite_with(max_retries=3))
        executor = ScriptedExecutor("failed")
        agent = fast_agent(queue, executor)
        await run_until(agent, lambda: agent.processed == 1)
        assert len(executor.calls) == 1
        assert queue.results[report.status.run_id][0].final

    async def test_retry_waits_for_its_backoff(self) -> None:
        clock = FakeClock()
        queue = InMemoryQueue(clock=clock)
        await enqueue_suite(queue, suite_with())
        executor = ScriptedExecutor("error")
        policy = RetryPolicy(base_s=30, jitter=0)
        agent = fast_agent(queue, executor, retry=policy)
        run = asyncio.create_task(agent.run())
        await eventually(lambda: queue.delayed)
        await asyncio.sleep(0.1)
        assert len(executor.calls) == 1  # still waiting out the 30s backoff
        clock.now += 31
        await eventually(lambda: len(executor.calls) == 2)
        agent.stop()
        await run


class TestReclaim:
    async def test_task_of_dead_worker_is_reclaimed_and_finished(self) -> None:
        clock = FakeClock()
        queue = InMemoryQueue(clock=clock)
        report = await enqueue_suite(queue, suite_with())
        [lost] = await queue.receive("dead", block_ms=10)  # then "dead" never renews
        agent = fast_agent(queue, ScriptedExecutor(), worker_id="w2")
        run = asyncio.create_task(agent.run())
        await asyncio.sleep(0.1)
        assert agent.processed == 0  # lease hasn't lapsed yet

        clock.now += 11
        await eventually(lambda: agent.processed == 1)
        agent.stop()
        await run

        [result] = queue.results[report.status.run_id]
        assert result.worker_id == "w2" and result.attempt == 0  # same attempt, rerun
        assert agent.reclaimed == 1
        assert lost.message_id not in queue.pending

    async def test_live_worker_keeps_its_lease(self) -> None:
        clock = FakeClock()
        queue = InMemoryQueue(clock=clock)
        await enqueue_suite(queue, suite_with())
        executor = ScriptedExecutor(delay=0.5)
        agent = fast_agent(queue, executor)
        run = asyncio.create_task(agent.run())
        await eventually(lambda: executor.running)
        clock.now += 100
        await asyncio.sleep(0.1)  # a few heartbeats renew the lease
        assert await queue.reclaim("thief", min_idle_s=10) == []
        agent.stop()
        await run
        assert agent.processed == 1

    async def test_task_that_keeps_killing_workers_is_dead_lettered(self) -> None:
        clock = FakeClock()
        queue = InMemoryQueue(clock=clock)
        report = await enqueue_suite(queue, suite_with())
        await queue.receive("dead1", block_ms=10)
        clock.now += 11
        await queue.reclaim("dead2", min_idle_s=10)  # delivery #2, also dies
        clock.now += 11
        executor = ScriptedExecutor()
        agent = fast_agent(queue, executor, max_deliveries=2)
        await run_until(agent, lambda: queue.dead)

        assert executor.calls == []  # never run a third time
        [(delivery, reason)] = queue.dead
        assert delivery.deliveries == 3 and "abandoned after 2 run(s)" in reason
        [result] = queue.results[report.status.run_id]
        assert result.status == "error" and result.final
        assert await queue.pending_count() == 0

    async def test_reclaim_grace_must_exceed_heartbeat(self) -> None:
        with pytest.raises(ValueError, match="reclaim_grace_s"):
            WorkerAgent(InMemoryQueue(), FakeExecutor(), heartbeat_interval_s=5, reclaim_grace_s=5)


class TestHeartbeatAndShutdown:
    async def test_heartbeat_while_running_and_cleared_on_stop(self) -> None:
        queue = InMemoryQueue()
        agent = fast_agent(queue, ScriptedExecutor())
        run = asyncio.create_task(agent.run())
        await eventually(lambda: "w1" in queue.heartbeats)
        assert await queue.live_workers() == ["w1"]
        agent.stop()
        await run
        assert await queue.live_workers() == []

    async def test_shutdown_timeout_abandons_long_task_to_be_reclaimed(self) -> None:
        queue = InMemoryQueue()
        await enqueue_suite(queue, suite_with())
        executor = ScriptedExecutor(delay=30)
        agent = fast_agent(queue, executor, shutdown_timeout_s=0.1)
        run = asyncio.create_task(agent.run())
        await eventually(lambda: executor.running)
        agent.stop()
        await asyncio.wait_for(run, timeout=2)
        assert executor.running == 0  # cancelled
        assert agent.processed == 0
        assert await queue.pending_count() == 1  # left for another worker


async def test_wait_for_results_settles_only_on_final_results() -> None:
    queue = InMemoryQueue()
    report = await enqueue_suite(queue, make_suite(1))
    (s,) = report.specs
    err = TaskResult.for_spec(s, status="error", worker_id="w").model_copy(update={"final": False})
    await queue.publish_result(err)
    await queue.publish_result(err)  # duplicate run of the same attempt
    retry = s.next_attempt()
    await queue.publish_result(TaskResult.for_spec(retry, status="passed", worker_id="w"))
    await queue.publish_result(TaskResult.for_spec(retry, status="failed", worker_id="x"))  # late

    attempts: list[int] = []
    await wait_for_results(queue, report, on_attempt=lambda _s, r: attempts.append(r.attempt))
    assert attempts == [0]
    assert report.results[s.task_id].status == "passed"
    assert report.attempts[s.task_id] == 2
    assert report.ok
