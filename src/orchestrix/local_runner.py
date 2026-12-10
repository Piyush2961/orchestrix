"""In-process runner for ``orx run --local``: no Redis, no controller.

Useful for developing plugins and for running small suites on one machine. Tasks run in a
thread pool (plugins spend their time waiting on subprocesses, so threads are enough).
For real process isolation and multiple machines, use the distributed worker (``orx worker``).
"""

from __future__ import annotations

import socket
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.events import EventBus, RunCompleted, RunStarted, TaskFinished, TaskStarted
from orchestrix.models import RunStatus, Suite, TaskResult, TaskSpec
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.worker.retry import RetryPolicy

ResultCallback = Callable[[TaskSpec, TaskResult], None]


@dataclass
class RunReport:
    suite: Suite
    status: RunStatus
    specs: list[TaskSpec]
    results: dict[str, TaskResult] = field(default_factory=dict)  # final result per task_id
    attempts: dict[str, int] = field(default_factory=dict)  # attempts used per task_id
    commit: str | None = None

    @property
    def ok(self) -> bool:
        return self.status.failed == 0 and self.status.errored == 0

    def to_view(self) -> RunView:
        """The same shape the controller reports, so one printer serves both paths."""
        tasks: list[TaskView] = []
        for spec in self.specs:
            view = TaskView(
                task_id=spec.task_id, plugin=spec.plugin, name=spec.name, tags=spec.tags
            )
            if (r := self.results.get(spec.task_id)) is not None:
                view.state = view.last_status = r.status
                view.attempts = self.attempts.get(spec.task_id, r.attempt + 1)
                view.worker_id = r.worker_id
                view.duration_ms = r.duration_ms
                view.error = r.error
                view.metrics = dict(r.metrics)
                view.labels = dict(r.labels)
                view.stdout_tail = r.stdout_tail
            tasks.append(view)
        return RunView(
            suite_name=self.suite.name,
            sharding=self.suite.sharding,
            status=self.status,
            tasks=tasks,
            commit=self.commit,
        )


class LocalRunner:
    def __init__(
        self,
        registry: PluginRegistry,
        *,
        jobs: int = 1,
        workdir: Path | None = None,
        worker_id: str | None = None,
        retry: RetryPolicy | None = None,
        on_result: ResultCallback | None = None,
        events: EventBus | None = None,
    ) -> None:
        if jobs < 1:
            raise ValueError("jobs must be >= 1")
        self.registry = registry
        self.jobs = jobs
        self.workdir = workdir or Path.cwd()
        self.worker_id = worker_id or f"local-{socket.gethostname()}"
        self.retry = retry or RetryPolicy.none()
        self.on_result = on_result
        self.events = events or EventBus()

    def validate(self, suite: Suite) -> list[str]:
        """Check every task's plugin exists and its params validate. Returns error messages."""
        errors = []
        for i, task in enumerate(suite.tasks, start=1):
            if (msg := self.registry.validate_params(task.plugin, task.params)) is not None:
                errors.append(f"task #{i}: {msg}")
        return errors

    def run(
        self, suite: Suite, run_id: str | None = None, *, commit: str | None = None
    ) -> RunReport:
        run_id = run_id or uuid.uuid4().hex
        specs = suite.to_task_specs(run_id)
        report = RunReport(
            suite=suite,
            status=RunStatus(run_id=run_id, state="running", total=len(specs)),
            specs=specs,
            commit=commit,
        )
        self.events.emit(RunStarted(run_id, suite.name, len(specs), commit))

        with ThreadPoolExecutor(max_workers=self.jobs, thread_name_prefix="orx-local") as pool:
            for spec, result in zip(specs, pool.map(self._run_with_retries, specs), strict=True):
                report.results[spec.task_id] = result
                report.attempts[spec.task_id] = result.attempt + 1
                report.status.record(result)
                if self.on_result:
                    self.on_result(spec, result)

        report.status.state = "completed" if report.ok else "failed"
        report.status.finished_at = datetime.now(UTC)
        self.events.emit(RunCompleted(report.to_view()))
        return report

    def _run_with_retries(self, spec: TaskSpec) -> TaskResult:
        while True:
            result = self._run_once(spec)
            if not self.retry.should_retry(spec, result):
                self._finished(spec, result)
                return result
            self._finished(spec, result.model_copy(update={"final": False}))
            time.sleep(self.retry.delay(spec.attempt))
            spec = spec.next_attempt()

    def _run_once(self, spec: TaskSpec) -> TaskResult:
        self.events.emit(TaskStarted(spec, self.worker_id))
        return self.registry.execute(spec, worker_id=self.worker_id, workdir=self.workdir)

    def _finished(self, spec: TaskSpec, result: TaskResult) -> None:
        self.events.emit(TaskFinished(spec, result, name=spec.name, plugin=spec.plugin))
