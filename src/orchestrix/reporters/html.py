"""A self-contained HTML report (one file, no external assets), rendered with Jinja2.

Jenkins archives it as a build artifact; the controller also serves it live at
``/runs/<id>/report.html``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from jinja2 import Environment, PackageLoader, select_autoescape

from orchestrix import __version__
from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.reporters.base import (
    FileReporter,
    format_metric,
    outcome,
    printable,
    run_duration_s,
    summary_line,
    task_label,
)

_env = Environment(
    loader=PackageLoader("orchestrix.reporters", "templates"),
    autoescape=select_autoescape(["html", "j2"]),
    trim_blocks=True,
    lstrip_blocks=True,
)
_env.filters["metric"] = format_metric
_env.filters["plain"] = printable

#: Order the table puts tasks in: the ones that need attention first.
_RANK = {"failed": 0, "error": 0, "timeout": 0, "not run": 1, "skipped": 2, "passed": 3}


def _duration(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    if seconds < 1:
        return f"{seconds * 1000:.0f} ms"
    if seconds < 120:
        return f"{seconds:.1f} s"
    minutes, secs = divmod(int(seconds), 60)
    return f"{minutes} min {secs} s"


def _task_row(position: int, task: TaskView) -> dict[str, Any]:
    state = outcome(task)
    return {
        "position": position,
        "label": task_label(task),
        "task": task,
        "state": state,
        "css": state.replace(" ", "-"),
        "duration": _duration(task.duration_ms / 1000) if task.duration_ms is not None else "—",
        "retried": task.attempts > 1,
        "open": state in ("failed", "error", "timeout"),
    }


def render(run: RunView, *, generated_at: datetime | None = None) -> str:
    s = run.status
    rows = [_task_row(i, t) for i, t in enumerate(run.tasks, start=1)]
    rows.sort(key=lambda r: (_RANK.get(r["state"], 9), r["position"]))
    pending = s.total - s.done
    segments = [
        (s.passed, "passed"),
        (s.failed, "failed"),
        (s.errored, "error"),
        (s.skipped, "skipped"),
        (pending, "not-run"),
    ]
    return _env.get_template("report.html.j2").render(
        run=run,
        status=s,
        rows=rows,
        ok=run.ok and pending == 0,
        summary=summary_line(run),
        duration=_duration(run_duration_s(run)),
        segments=[(n, css, 100 * n / s.total) for n, css in segments if n and s.total],
        pending=pending,
        flaky=sum(1 for r in rows if r["retried"] and r["state"] == "passed"),
        generated_at=(generated_at or datetime.now(UTC)).strftime("%Y-%m-%d %H:%M:%S UTC"),
        created_at=s.created_at.strftime("%Y-%m-%d %H:%M:%S UTC"),
        version=__version__,
    )


class HtmlReporter(FileReporter):
    name = "html"

    def render(self, run: RunView) -> str:
        return render(run)
