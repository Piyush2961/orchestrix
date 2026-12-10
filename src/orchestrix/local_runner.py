"""In-process runner for ``orx run --local``: no Redis, no controller.

Useful for developing plugins and for running small suites on one machine. Tasks run in a
thread pool (plugins spend their time waiting on subprocesses, so threads are enough).
Distributed execution with real process isolation arrives with the worker in Phase 3.
"""

from __future__ import annotations

import socket
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from orchestrix.models import RunStatus, Suite, TaskResult, TaskSpec
from orchestrix.plugins.base import PluginContext
from orchestrix.plugins.registry import PluginRegistry, UnknownPluginError

ResultCallback = Callable[[TaskSpec, TaskResult], None]


@dataclass
class RunReport:
    suite: Suite
    status: RunStatus
    specs: list[TaskSpec]
    results: dict[str, TaskResult] = field(default_factory=dict)  # final result per task_id
    attempts: dict[str, int] = field(default_factory=dict)  # attempts used per task_id

    @property
    def ok(self) -> bool:
        return self.status.failed == 0 and self.status.errored == 0


class LocalRunner:
    def __init__(
        self,
        registry: PluginRegistry,
        *,
        jobs: int = 1,
        workdir: Path | None = None,
        worker_id: str | None = None,
        on_result: ResultCallback | None = None,
    ) -> None:
        if jobs < 1:
            raise ValueError("jobs must be >= 1")
        self.registry = registry
        self.jobs = jobs
        self.workdir = workdir or Path.cwd()
        self.worker_id = worker_id or f"local-{socket.gethostname()}"
        self.on_result = on_result

    def validate(self, suite: Suite) -> list[str]:
        """Check every task's plugin exists and its params validate. Returns error messages."""
        errors = []
        for i, task in enumerate(suite.tasks, start=1):
            if (msg := self.registry.validate_params(task.plugin, task.params)) is not None:
                errors.append(f"task #{i}: {msg}")
        return errors

    def run(self, suite: Suite, run_id: str | None = None) -> RunReport:
        run_id = run_id or uuid.uuid4().hex
        specs = suite.to_task_specs(run_id)
        report = RunReport(
            suite=suite,
            status=RunStatus(run_id=run_id, state="running", total=len(specs)),
            specs=specs,
        )

        with ThreadPoolExecutor(max_workers=self.jobs, thread_name_prefix="orx-local") as pool:
            for spec, result in zip(specs, pool.map(self._run_with_retries, specs), strict=True):
                report.results[spec.task_id] = result
                report.attempts[spec.task_id] = result.attempt + 1
                report.status.record(result)
                if self.on_result:
                    self.on_result(spec, result)

        report.status.state = "completed" if report.ok else "failed"
        report.status.finished_at = datetime.now(UTC)
        return report

    def _run_with_retries(self, spec: TaskSpec) -> TaskResult:
        while True:
            result = self._run_once(spec)
            if not (result.is_retryable and spec.can_retry()):
                return result
            spec = spec.next_attempt()

    def _run_once(self, spec: TaskSpec) -> TaskResult:
        ctx = PluginContext.for_task(spec, self.worker_id, self.workdir)
        try:
            plugin = self.registry.create(spec.plugin, ctx)
        except UnknownPluginError as exc:
            now = datetime.now(UTC)
            return TaskResult(
                task_id=spec.task_id,
                run_id=spec.run_id,
                status="error",
                started_at=now,
                finished_at=now,
                worker_id=self.worker_id,
                attempt=spec.attempt,
                error=str(exc),
            )
        return plugin.execute(spec.params)
