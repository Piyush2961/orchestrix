"""Run state machine and the tracker service, against the in-memory queue and store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence

import pytest

from orchestrix.controller.planner import plan_suite
from orchestrix.controller.run_tracker import (
    Applied,
    InvalidTransitionError,
    RunTracker,
    TrackedRun,
)
from orchestrix.controller.schemas import RunRecord, cursor_before
from orchestrix.controller.store import InMemoryRunStore
from orchestrix.models import Suite, TaskResult, TaskStatus
from orchestrix.queue import InMemoryQueue
from orchestrix.storage.base import ResultSink
from orchestrix.worker.agent import WorkerAgent
from tests.unit.test_worker_agent import FakeExecutor, make_suite


def tracked(n: int = 2) -> TrackedRun:
    suite = make_suite(n)
    run = TrackedRun.create("r1", suite, plan_suite(suite, "r1"))
    run.transition("running")
    return run


def result(
    run: TrackedRun, i: int, status: TaskStatus = "passed", *, attempt: int = 0, final: bool = True
) -> TaskResult:
    spec = run.record.specs[i]
    r = TaskResult.for_spec(
        spec.model_copy(update={"attempt": attempt}), status=status, worker_id="w"
    )
    return r.model_copy(update={"final": final})


class TestStateMachine:
    def test_new_run_is_pending_with_queued_tasks(self) -> None:
        suite = make_suite(3)
        run = TrackedRun.create("r1", suite, plan_suite(suite, "r1"))
        assert run.status.state == "pending"
        assert run.status.total == 3
        assert [t.state for t in run.record.tasks] == ["queued"] * 3
        assert len(run.record.specs) == 3

    @pytest.mark.parametrize(
        ("path", "bad"),
        [
            (["running", "completed"], "running"),
            (["running", "failed"], "cancelled"),
            (["cancelled"], "running"),
            ([], "completed"),
        ],
    )
    def test_illegal_transitions_are_refused(self, path: list[str], bad: str) -> None:
        suite = make_suite(1)
        run = TrackedRun.create("r1", suite, plan_suite(suite, "r1"))
        for state in path:
            run.transition(state)  # type: ignore[arg-type]
        with pytest.raises(InvalidTransitionError):
            run.transition(bad)  # type: ignore[arg-type]

    def test_all_passed_completes(self) -> None:
        run = tracked(2)
        assert run.apply(result(run, 0)) is Applied.FINAL
        assert run.status.state == "running"
        assert run.status.finished_at is None
        run.apply(result(run, 1))
        assert run.status.model_dump()["state"] == "completed"  # (dodges mypy's narrowing)
        assert run.status.finished_at is not None
        assert run.settled

    def test_any_failure_fails_the_run(self) -> None:
        run = tracked(2)
        run.apply(result(run, 0, "failed"))
        run.apply(result(run, 1, "skipped"))
        assert run.status.state == "failed"
        assert (run.status.failed, run.status.skipped) == (1, 1)

    def test_retry_attempts_then_final(self) -> None:
        run = tracked(1)
        assert run.apply(result(run, 0, "error", attempt=0, final=False)) is Applied.ATTEMPT
        task = run.record.tasks[0]
        assert (task.state, task.attempts) == ("retrying", 1)
        # the same attempt reported again (a reclaimed duplicate) counts once
        assert run.apply(result(run, 0, "error", attempt=0, final=False)) is Applied.IGNORED
        assert run.apply(result(run, 0, "passed", attempt=1)) is Applied.FINAL
        assert (task.state, task.attempts) == ("passed", 2)
        assert run.status.state == "completed"

    def test_first_final_result_wins(self) -> None:
        run = tracked(2)
        run.apply(result(run, 0, "passed"))
        assert run.apply(result(run, 0, "failed")) is Applied.IGNORED
        assert run.status.passed == 1 and run.status.failed == 0

    def test_results_of_other_tasks_are_ignored(self) -> None:
        run, other = tracked(1), tracked(1)
        assert run.apply(result(other, 0)) is Applied.IGNORED
        assert run.status.done == 0

    def test_cancelled_run_stays_cancelled_while_skips_arrive(self) -> None:
        run = tracked(2)
        run.apply(result(run, 0))
        run.transition("cancelled")
        run.apply(result(run, 1, "skipped"))
        assert run.status.state == "cancelled"
        assert run.settled


# --------------------------------------------------------------------------- service


async def eventually(predicate: Callable[[], object], limit_s: float = 5.0) -> None:
    async with asyncio.timeout(limit_s):
        while not predicate():  # noqa: ASYNC110 - polling is fine in tests
            await asyncio.sleep(0.01)


@pytest.fixture
async def worker(queue: InMemoryQueue) -> AsyncIterator[WorkerAgent]:
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    task = asyncio.create_task(agent.run())
    yield agent
    agent.stop()
    await task


@pytest.fixture
def queue() -> InMemoryQueue:
    return InMemoryQueue()


@pytest.fixture
def store() -> InMemoryRunStore:
    return InMemoryRunStore()


@pytest.fixture
async def tracker(queue: InMemoryQueue, store: InMemoryRunStore) -> AsyncIterator[RunTracker]:
    t = RunTracker(queue, store, block_ms=20, retry_s=0.01)
    await t.start()
    yield t
    await t.stop()


async def test_submitted_run_is_followed_to_completion(
    tracker: RunTracker, store: InMemoryRunStore, worker: WorkerAgent
) -> None:
    run = await tracker.submit(make_suite(4))
    assert tracker.active_runs == 1
    await eventually(lambda: tracker.active_runs == 0)
    record = await tracker.get(run.run_id)
    assert record is not None
    assert record.status.state == "completed"
    assert record.status.passed == 4
    assert {t.worker_id for t in record.tasks} == {"w1"}
    stored = await store.get(run.run_id)
    assert stored is not None and stored.status.state == "completed"
    assert await store.active() == []


async def test_progress_is_visible_while_running(tracker: RunTracker, queue: InMemoryQueue) -> None:
    run = await tracker.submit(make_suite(2))
    record = await tracker.get(run.run_id)
    assert record is not None and record.status.state == "running"
    await queue.publish_result(result(run, 0))
    await eventually(lambda: run.status.done == 1)
    view = await tracker.get(run.run_id)
    assert view is not None and [t.state for t in view.tasks] == ["passed", "queued"]


async def test_restarted_tracker_resumes_unfinished_runs(
    queue: InMemoryQueue, store: InMemoryRunStore
) -> None:
    first = RunTracker(queue, store, block_ms=20)
    run = await first.submit(make_suite(2))
    await queue.publish_result(result(run, 0))
    await eventually(lambda: run.status.done == 1)
    await first.stop()  # the controller goes away mid-run

    await queue.publish_result(result(run, 1))  # a worker finishes while it's down
    await queue.publish_result(result(run, 0))  # and a duplicate of an earlier result
    second = RunTracker(queue, store, block_ms=20)
    await second.start()
    try:
        assert second.active_runs == 1
        await eventually(lambda: second.active_runs == 0)
    finally:
        await second.stop()
    record = await store.get(run.run_id)
    assert record is not None
    assert record.status.state == "completed"
    assert record.status.passed == 2  # the duplicate wasn't counted twice


async def test_run_interrupted_while_enqueueing_is_enqueued_on_resume(
    queue: InMemoryQueue, store: InMemoryRunStore, worker: WorkerAgent
) -> None:
    suite = make_suite(3)
    run = TrackedRun.create("r-crashed", suite, plan_suite(suite, "r-crashed"))
    await store.save(run.record)  # saved as pending, then the controller died

    tracker = RunTracker(queue, store, block_ms=20)
    await tracker.start()
    try:
        await eventually(lambda: tracker.active_runs == 0)
    finally:
        await tracker.stop()
    record = await store.get("r-crashed")
    assert record is not None
    assert record.status.state == "completed" and record.status.passed == 3


async def test_cancel_skips_queued_tasks(tracker: RunTracker, queue: InMemoryQueue) -> None:
    run = await tracker.submit(make_suite(3))
    record = await tracker.cancel(run.run_id)
    assert record is not None and record.status.state == "cancelled"
    assert await queue.is_cancelled(run.run_id)

    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w", block_ms=20)
    task = asyncio.create_task(agent.run())
    try:
        await eventually(lambda: tracker.active_runs == 0)
    finally:
        agent.stop()
        await task
    final = await tracker.get(run.run_id)
    assert final is not None
    assert final.status.state == "cancelled"
    assert final.status.skipped == 3


async def test_cancel_unknown_or_finished_run(tracker: RunTracker, worker: WorkerAgent) -> None:
    assert await tracker.cancel("nope") is None
    run = await tracker.submit(make_suite(1))
    await eventually(lambda: tracker.active_runs == 0)
    with pytest.raises(InvalidTransitionError):
        await tracker.cancel(run.run_id)


async def test_recent_lists_newest_first(tracker: RunTracker) -> None:
    a = await tracker.submit(Suite.model_validate({"name": "a", "tasks": [{"plugin": "x"}]}))
    b = await tracker.submit(Suite.model_validate({"name": "b", "tasks": [{"plugin": "x"}]}))
    assert [r.run_id for r in await tracker.recent()] == [b.run_id, a.run_id]
    assert len(await tracker.recent(limit=1)) == 1


# --------------------------------------------------------------------------- long-term storage


class RecordingSink(ResultSink):
    """Remembers what was written; ``down`` makes every write fail (a database outage)."""

    name = "recording"

    def __init__(self) -> None:
        self.down = False
        self.writes = 0
        self.results: dict[tuple[str, int], TaskResult] = {}  # first write wins, like the real ones
        self.states: list[str] = []

    async def write(self, run: RunRecord, results: Sequence[TaskResult]) -> None:
        if self.down:
            raise ConnectionError("database is down")
        self.writes += 1
        self.states.append(run.status.state)
        for r in results:
            self.results.setdefault((r.task_id, r.attempt), r)

    async def ping(self) -> bool:
        return not self.down


@pytest.fixture
def sink() -> RecordingSink:
    return RecordingSink()


@pytest.fixture
async def archiving(
    queue: InMemoryQueue, store: InMemoryRunStore, sink: RecordingSink
) -> AsyncIterator[RunTracker]:
    t = RunTracker(
        queue, store, sinks=[sink], block_ms=20, retry_s=0.01, archive_backoff_max_s=0.05
    )
    await t.start()
    yield t
    await t.stop()


async def test_every_attempt_and_the_final_run_state_reach_storage(
    archiving: RunTracker, queue: InMemoryQueue, sink: RecordingSink
) -> None:
    run = await archiving.submit(make_suite(2))
    await eventually(lambda: sink.writes >= 1)
    assert sink.states[0] == "running"  # the run is stored as soon as it starts

    await queue.publish_result(result(run, 0, "error", final=False))
    await queue.publish_result(result(run, 0, "passed", attempt=1))
    await queue.publish_result(result(run, 1, "passed"))
    await eventually(lambda: archiving.active_runs == 0)

    spec0, spec1 = run.record.specs
    assert set(sink.results) == {(spec0.task_id, 0), (spec0.task_id, 1), (spec1.task_id, 0)}
    assert sink.states[-1] == "completed"
    assert run.record.archived


async def test_storage_outage_does_not_stall_progress_and_is_caught_up(
    archiving: RunTracker, queue: InMemoryQueue, store: InMemoryRunStore, sink: RecordingSink
) -> None:
    sink.down = True
    run = await archiving.submit(make_suite(2))
    await queue.publish_result(result(run, 0))
    await queue.publish_result(result(run, 1))
    await eventually(lambda: run.settled)  # live progress carries on
    assert run.status.state == "completed"
    assert sink.results == {}
    await asyncio.sleep(0.1)
    assert archiving.active_runs == 1  # still following: its results aren't stored yet
    assert [r.run_id for r in await store.active()] == [run.run_id]

    sink.down = False
    await eventually(lambda: archiving.active_runs == 0)
    assert len(sink.results) == 2 and sink.states[-1] == "completed"
    assert await store.active() == []


async def test_restarted_tracker_finishes_storing_a_settled_run(
    queue: InMemoryQueue, store: InMemoryRunStore, sink: RecordingSink
) -> None:
    sink.down = True
    first = RunTracker(queue, store, sinks=[sink], block_ms=20, retry_s=0.01)
    run = await first.submit(make_suite(1))
    await queue.publish_result(result(run, 0))
    await eventually(lambda: run.settled)
    await first.stop()  # the controller stops before the database came back

    sink.down = False
    second = RunTracker(queue, store, sinks=[sink], block_ms=20, retry_s=0.01)
    await second.start()
    try:
        await eventually(lambda: second.active_runs == 0)
    finally:
        await second.stop()
    assert len(sink.results) == 1 and sink.states[-1] == "completed"


async def test_cancelling_a_run_stores_the_new_state(
    archiving: RunTracker, sink: RecordingSink
) -> None:
    run = await archiving.submit(make_suite(2))
    await archiving.cancel(run.run_id)
    await eventually(lambda: "cancelled" in sink.states)


def test_cursor_order_handles_stream_ids_and_offsets() -> None:
    assert cursor_before("0", "1700000000000-0")
    assert cursor_before("1700000000000-1", "1700000000001-0")
    assert cursor_before("1700000000000-1", "1700000000000-2")
    assert not cursor_before("1700000000000-2", "1700000000000-2")
    assert cursor_before("9", "10")  # numeric, not lexicographic
