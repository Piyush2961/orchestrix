"""Run state machine, and the service that drives runs through it.

A run moves ``pending -> running -> completed | failed``; ``pending`` and ``running`` runs can
also be ``cancelled``. :class:`TrackedRun` holds one run and folds task results into it;
:class:`RunTracker` creates runs, enqueues their tasks and follows each run's results stream
in a background task, persisting the record as it goes.

The results stream is the source of truth. Folding is idempotent (a task settles on its first
final result; an attempt counts once), so after a restart the tracker resumes from the last
saved cursor, and re-reading a few results it had already seen changes nothing. Likewise a
run that crashed half-enqueued is simply enqueued again: duplicate messages are harmless
under at-least-once delivery.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from datetime import UTC, datetime
from enum import StrEnum

from orchestrix.controller.planner import PlannedTask, plan_suite
from orchestrix.controller.schemas import RunRecord, TaskView
from orchestrix.controller.store import RunStore
from orchestrix.models import RunState, RunStatus, Suite, TaskResult
from orchestrix.queue.base import TaskQueue

log = logging.getLogger(__name__)

TRANSITIONS: dict[RunState, frozenset[RunState]] = {
    "pending": frozenset({"running", "cancelled"}),
    "running": frozenset({"completed", "failed", "cancelled"}),
    "completed": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
}


class InvalidTransitionError(Exception):
    def __init__(self, run_id: str, current: RunState, target: RunState) -> None:
        super().__init__(f"run {run_id} is {current}; it cannot become {target}")
        self.current = current
        self.target = target


class Applied(StrEnum):
    IGNORED = "ignored"  # unknown task, a duplicate, or the task already settled
    ATTEMPT = "attempt"  # a failed attempt that will be retried
    FINAL = "final"  # the task settled


class TrackedRun:
    def __init__(self, record: RunRecord) -> None:
        self.record = record
        self._tasks = {t.task_id: t for t in record.tasks}

    @classmethod
    def create(cls, run_id: str, suite: Suite, plan: list[PlannedTask]) -> TrackedRun:
        record = RunRecord(
            suite_name=suite.name,
            sharding=suite.sharding,
            status=RunStatus(run_id=run_id, total=len(plan)),
            tasks=[
                TaskView(
                    task_id=p.spec.task_id, plugin=p.spec.plugin, tags=p.spec.tags, stream_tag=p.tag
                )
                for p in plan
            ],
            specs=[p.spec for p in plan],
        )
        return cls(record)

    @property
    def run_id(self) -> str:
        return self.record.run_id

    @property
    def status(self) -> RunStatus:
        return self.record.status

    @property
    def settled(self) -> bool:
        """Every task has its final result."""
        return self.status.done >= self.status.total

    def transition(self, target: RunState) -> None:
        current = self.status.state
        if target not in TRANSITIONS[current]:
            raise InvalidTransitionError(self.run_id, current, target)
        self.status.state = target
        if target in ("completed", "failed", "cancelled"):
            self.status.finished_at = datetime.now(UTC)

    def apply(self, result: TaskResult) -> Applied:
        task = self._tasks.get(result.task_id)
        if task is None or task.settled:
            return Applied.IGNORED
        if not result.final:
            if result.attempt + 1 <= task.attempts:
                return Applied.IGNORED  # a duplicate run of an attempt we've already seen
            task.state = "retrying"
            task.last_status = result.status
            task.attempts = result.attempt + 1
            task.worker_id = result.worker_id
            task.error = result.error
            return Applied.ATTEMPT

        task.state = result.status
        task.last_status = result.status
        task.attempts = max(task.attempts, result.attempt + 1)
        task.worker_id = result.worker_id
        task.duration_ms = result.duration_ms
        task.error = result.error
        task.metrics = dict(result.metrics)
        task.stdout_tail = result.stdout_tail
        self.status.record(result)
        if self.settled and self.status.state == "running":
            self.transition("completed" if self.record.ok else "failed")
        return Applied.FINAL


class RunTracker:
    def __init__(
        self, queue: TaskQueue, store: RunStore, *, block_ms: int = 1000, retry_s: float = 1.0
    ) -> None:
        self.queue = queue
        self.store = store
        self.block_ms = block_ms
        self.retry_s = retry_s
        self._runs: dict[str, TrackedRun] = {}  # runs being followed
        self._followers: dict[str, asyncio.Task[None]] = {}

    @property
    def active_runs(self) -> int:
        return len(self._runs)

    async def start(self) -> None:
        """Resume following runs that were unfinished when the controller last stopped."""
        for record in await self.store.active():
            run = TrackedRun(record)
            log.info("resuming run %s at %s", run.run_id, record.cursor)
            self._follow(run)

    async def stop(self) -> None:
        followers = list(self._followers.values())
        for task in followers:
            task.cancel()
        await asyncio.gather(*followers, return_exceptions=True)
        self._followers.clear()
        self._runs.clear()

    async def submit(self, suite: Suite) -> TrackedRun:
        run_id = uuid.uuid4().hex
        plan = plan_suite(suite, run_id)
        run = TrackedRun.create(run_id, suite, plan)
        await self.store.save(run.record)  # pending: visible before any task can finish
        for planned in plan:
            await self.queue.enqueue(planned.spec, tag=planned.tag)
        run.transition("running")
        await self.store.save(run.record)
        self._follow(run)
        log.info("run %s: %d task(s) of %s enqueued", run_id, len(plan), suite.name)
        return run

    async def get(self, run_id: str) -> RunRecord | None:
        if run := self._runs.get(run_id):
            return run.record
        return await self.store.get(run_id)

    async def recent(self, limit: int = 20) -> list[RunRecord]:
        stored = await self.store.recent(limit)
        return [self._runs[r.run_id].record if r.run_id in self._runs else r for r in stored]

    async def cancel(self, run_id: str) -> RunRecord | None:
        """Stop the run's queued tasks: workers report them as ``skipped``.

        Raises :class:`InvalidTransitionError` if the run already finished.
        """
        run = self._runs.get(run_id)
        if run is None:
            record = await self.store.get(run_id)
            if record is None:
                return None
            run = TrackedRun(record)
        run.transition("cancelled")
        await self.queue.cancel_run(run_id)
        await self.store.save(run.record)
        return run.record

    # -- following ------------------------------------------------------------------------------

    def _follow(self, run: TrackedRun) -> None:
        self._runs[run.run_id] = run
        task = asyncio.create_task(self._follow_loop(run), name=f"follow-{run.run_id}")
        self._followers[run.run_id] = task

    async def _follow_loop(self, run: TrackedRun) -> None:
        try:
            if run.status.state == "pending":
                await self._enqueue_again(run)
            while not run.settled:
                try:
                    results, cursor = await self.queue.read_results(
                        run.run_id, run.record.cursor, block_ms=self.block_ms
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("reading results of run %s failed; retrying", run.run_id)
                    await asyncio.sleep(self.retry_s)
                    continue
                changed = [run.apply(r) for r in results]
                if cursor != run.record.cursor or any(c is not Applied.IGNORED for c in changed):
                    run.record.cursor = cursor
                    await self.store.save(run.record)
            log.info("run %s %s: %s", run.run_id, run.status.state, _counts(run.status))
        finally:
            self._followers.pop(run.run_id, None)
            self._runs.pop(run.run_id, None)
            with contextlib.suppress(Exception):
                await asyncio.shield(self.store.save(run.record))

    async def _enqueue_again(self, run: TrackedRun) -> None:
        log.warning("run %s was interrupted while enqueueing; enqueueing again", run.run_id)
        tags = {t.task_id: t.stream_tag for t in run.record.tasks}
        for spec in run.record.specs:
            await self.queue.enqueue(spec, tag=tags.get(spec.task_id))
        run.transition("running")
        await self.store.save(run.record)


def _counts(s: RunStatus) -> str:
    return (
        f"{s.passed} passed, {s.failed} failed, {s.errored} errored, {s.skipped} skipped "
        f"of {s.total}"
    )
