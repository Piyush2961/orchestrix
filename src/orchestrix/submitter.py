"""Enqueue a suite and wait for its results, straight through the queue.

This is the controller-less path behind ``orx run`` until the FastAPI controller (Phase 5)
takes over planning and run tracking.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from orchestrix.local_runner import RunReport
from orchestrix.models import RunStatus, Suite, TaskResult, TaskSpec
from orchestrix.queue.base import TaskQueue, routing_tag

ResultCallback = Callable[[TaskSpec, TaskResult], None]


async def enqueue_suite(queue: TaskQueue, suite: Suite, run_id: str | None = None) -> RunReport:
    run_id = run_id or uuid.uuid4().hex
    specs = suite.to_task_specs(run_id)
    for spec in specs:
        await queue.enqueue(spec, tag=routing_tag(spec, suite.sharding))
    return RunReport(
        suite=suite,
        status=RunStatus(run_id=run_id, state="running", total=len(specs)),
        specs=specs,
    )


async def wait_for_results(
    queue: TaskQueue,
    report: RunReport,
    *,
    on_result: ResultCallback | None = None,
    on_attempt: ResultCallback | None = None,
) -> RunReport:
    """Collect results until every task has a final one.

    ``on_attempt`` sees attempts that will be retried; ``on_result`` sees each task's final
    result once. Duplicates (a task run twice after its worker was presumed dead) and results
    for tasks that are already settled are ignored.
    """
    by_id = {spec.task_id: spec for spec in report.specs}
    seen: set[tuple[str, int, bool]] = set()
    cursor = "0"
    while len(report.results) < len(report.specs):
        results, cursor = await queue.read_results(report.status.run_id, cursor, block_ms=1000)
        for result in results:
            key = (result.task_id, result.attempt, result.final)
            spec = by_id.get(result.task_id)
            if spec is None or key in seen or result.task_id in report.results:
                continue
            seen.add(key)
            if not result.final:
                if on_attempt:
                    on_attempt(spec, result)
                continue
            report.results[result.task_id] = result
            report.attempts[result.task_id] = result.attempt + 1
            report.status.record(result)
            if on_result:
                on_result(spec, result)
    report.status.state = "completed" if report.ok else "failed"
    report.status.finished_at = datetime.now(UTC)
    return report
