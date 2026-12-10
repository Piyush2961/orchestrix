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

The same follower writes the run and its results to long-term storage (the sinks: SQL,
Mongo). That has its own cursor, ``archive_cursor``, so a database outage never holds up live
progress: writes that fail are retried with backoff by re-reading the stream from the archive
cursor, and a run stays "active" (resumed after a restart) until its results are stored. Sinks
are idempotent, so writing a result twice is harmless.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from enum import StrEnum

from orchestrix.controller.planner import PlannedTask, plan_suite
from orchestrix.controller.schemas import RunRecord, RunView, TaskView, cursor_before
from orchestrix.controller.store import RunStore
from orchestrix.events import EventBus, RunCompleted, RunStarted, TaskFinished
from orchestrix.models import RunState, RunStatus, Suite, TaskResult
from orchestrix.queue.base import TaskQueue
from orchestrix.storage.base import ResultSink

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
    def create(
        cls, run_id: str, suite: Suite, plan: list[PlannedTask], *, commit: str | None = None
    ) -> TrackedRun:
        record = RunRecord(
            suite_name=suite.name,
            sharding=suite.sharding,
            status=RunStatus(run_id=run_id, total=len(plan)),
            tasks=[
                TaskView(
                    task_id=p.spec.task_id,
                    plugin=p.spec.plugin,
                    name=p.spec.name,
                    tags=p.spec.tags,
                    stream_tag=p.tag,
                )
                for p in plan
            ],
            specs=[p.spec for p in plan],
            commit=commit,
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
        return self.record.settled

    def transition(self, target: RunState) -> None:
        current = self.status.state
        if target not in TRANSITIONS[current]:
            raise InvalidTransitionError(self.run_id, current, target)
        self.status.state = target
        self.record.archive_dirty = True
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
        task.labels = dict(result.labels)
        task.stdout_tail = result.stdout_tail
        self.status.record(result)
        if self.settled and self.status.state == "running":
            self.transition("completed" if self.record.ok else "failed")
        return Applied.FINAL


class RunTracker:
    def __init__(
        self,
        queue: TaskQueue,
        store: RunStore,
        *,
        sinks: Sequence[ResultSink] = (),
        block_ms: int = 1000,
        retry_s: float = 1.0,
        archive_backoff_max_s: float = 30.0,
        events: EventBus | None = None,
    ) -> None:
        self.queue = queue
        self.store = store
        self.sinks = list(sinks)
        self.block_ms = block_ms
        self.retry_s = retry_s
        self.archive_backoff_max_s = archive_backoff_max_s
        #: RunStarted, TaskFinished (every attempt) and RunCompleted, for reporters.
        self.events = events or EventBus()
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

    async def submit(self, suite: Suite, *, commit: str | None = None) -> TrackedRun:
        run_id = uuid.uuid4().hex
        plan = plan_suite(suite, run_id)
        run = TrackedRun.create(run_id, suite, plan, commit=commit)
        await self.store.save(run.record)  # pending: visible before any task can finish
        for planned in plan:
            await self.queue.enqueue(planned.spec, tag=planned.tag)
        run.transition("running")
        await self.store.save(run.record)
        self._follow(run)
        log.info("run %s: %d task(s) of %s enqueued", run_id, len(plan), suite.name)
        await self.events.emit_async(RunStarted(run_id, suite.name, len(plan), commit))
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
        if run_id not in self._runs:  # no follower to write the new state to storage
            await self._archive(run)
        await self.store.save(run.record)
        return run.record

    # -- following ------------------------------------------------------------------------------

    def _follow(self, run: TrackedRun) -> None:
        self._runs[run.run_id] = run
        task = asyncio.create_task(self._follow_loop(run), name=f"follow-{run.run_id}")
        self._followers[run.run_id] = task

    async def _follow_loop(self, run: TrackedRun) -> None:
        loop = asyncio.get_running_loop()
        rec = run.record
        failures = 0  # consecutive failed storage writes
        retry_archive_at = 0.0

        async def archive(fresh: list[TaskResult] | None = None) -> None:
            nonlocal failures, retry_archive_at
            if await self._archive(run, fresh):
                failures = 0
            else:
                failures += 1
                delay = min(self.archive_backoff_max_s, self.retry_s * 2 ** min(failures - 1, 10))
                retry_archive_at = loop.time() + delay

        try:
            if run.status.state == "pending":
                await self._enqueue_again(run)
            while True:
                if not rec.archived and loop.time() >= retry_archive_at:
                    await archive()  # catch up from archive_cursor, and/or write the run's row
                    await self.store.save(rec)
                if run.settled:
                    if rec.archived:
                        break
                    await asyncio.sleep(max(0.0, retry_archive_at - loop.time()))
                    continue

                start = rec.cursor
                try:
                    results, cursor = await self.queue.read_results(
                        run.run_id, start, block_ms=self.block_ms
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("reading results of run %s failed; retrying", run.run_id)
                    await asyncio.sleep(self.retry_s)
                    continue
                was_settled = run.settled
                changed = [run.apply(r) for r in results]
                if cursor == start and all(c is Applied.IGNORED for c in changed):
                    continue
                rec.cursor = cursor
                if failures == 0 and not cursor_before(rec.archive_cursor, start):
                    await archive(results)  # storage is in step: write just this batch
                await self.store.save(rec)
                await self._publish(
                    run, results, changed, completed=run.settled and not was_settled
                )
            log.info("run %s %s: %s", run.run_id, run.status.state, _counts(run.status))
        finally:
            self._followers.pop(run.run_id, None)
            self._runs.pop(run.run_id, None)
            with contextlib.suppress(Exception):
                await asyncio.shield(self.store.save(rec))

    async def _publish(
        self,
        run: TrackedRun,
        results: list[TaskResult],
        changed: list[Applied],
        *,
        completed: bool,
    ) -> None:
        """Tell subscribers about the attempts just applied, and the run if it just settled."""
        if self.events.has_subscribers(TaskFinished):
            specs = {s.task_id: s for s in run.record.specs}
            for result, applied in zip(results, changed, strict=True):
                if applied is Applied.IGNORED:
                    continue
                spec = specs.get(result.task_id)
                await self.events.emit_async(
                    TaskFinished(
                        spec,
                        result,
                        name=spec.name if spec else "",
                        plugin=spec.plugin if spec else "",
                    )
                )
        if completed:
            view = RunView.model_validate(run.record.model_dump(include=set(RunView.model_fields)))
            await self.events.emit_async(RunCompleted(view))

    async def _archive(self, run: TrackedRun, fresh: list[TaskResult] | None = None) -> bool:
        """Write the run, and its results up to ``cursor``, to every sink. False on failure.

        ``fresh`` is the batch just read from where the archive had got to; without it the
        results since ``archive_cursor`` are read back from the stream.
        """
        rec = run.record
        upto = rec.cursor
        if self.sinks:
            try:
                if fresh is None:
                    fresh, read_to = await self.queue.read_results(
                        run.run_id, rec.archive_cursor, block_ms=None
                    )
                    if fresh:  # (none: the stream expired, so there's nothing left to write)
                        upto = read_to
                for sink in self.sinks:
                    await sink.write(rec, fresh)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("storing run %s failed (will retry): %s", run.run_id, exc)
                log.debug("storage failure", exc_info=True)
                return False
        if cursor_before(rec.archive_cursor, upto):
            rec.archive_cursor = upto
        rec.archive_dirty = False
        return True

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
