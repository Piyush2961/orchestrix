"""A Markdown summary: the GitHub PR comment, and the GitHub Actions job summary.

``orx run suite.yaml --markdown "$GITHUB_STEP_SUMMARY"`` appends it to the job's summary page.
"""

from __future__ import annotations

from pathlib import Path

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.reporters.base import (
    Reporter,
    ReporterError,
    outcome,
    run_duration_s,
    summary_line,
    task_label,
)

ICONS = {
    "passed": "✅",
    "failed": "❌",
    "error": "💥",
    "timeout": "⏱️",
    "skipped": "⏭️",
    "not run": "⏳",
}
#: Rows listed in full; the rest are counted. Keeps PR comments readable on big suites.
MAX_ROWS = 50
ERROR_CHARS = 200


def _cell(text: str) -> str:
    """Make text safe for one Markdown table cell."""
    return " ".join(text.split()).replace("|", "\\|").replace("<", "&lt;")


def _row(task: TaskView) -> str:
    state = outcome(task)
    duration = f"{task.duration_ms / 1000:.1f} s" if task.duration_ms is not None else ""
    note = task.error or ""
    if len(note) > ERROR_CHARS:
        note = note[: ERROR_CHARS - 1] + "…"
    if task.attempts > 1:
        note = f"{task.attempts} attempts. {note}".strip()
    return (
        f"| {ICONS.get(state, '')} {state} | {_cell(task_label(task))} | {_cell(task.plugin)} "
        f"| {duration} | {_cell(note)} |"
    )


def render(run: RunView, *, link: str | None = None) -> str:
    s = run.status
    pending = s.total - s.done
    ok = run.ok and pending == 0
    icon = "✅" if ok else ("⏳" if pending and run.ok else "❌")
    lines = [f"### {icon} Orchestrix: {_cell(run.suite_name)}", ""]
    meta = [f"**{summary_line(run)}**"]
    if (seconds := run_duration_s(run)) is not None:
        meta.append(f"{seconds:.1f} s")
    if run.commit:
        meta.append(f"commit `{run.commit[:12]}`")
    meta.append(f"run `{run.run_id[:12]}`")
    lines.append(" · ".join(meta))
    if link:
        lines += ["", f"[Full report]({link})"]

    # Problems first; passed tasks only if there's room.
    attention = [t for t in run.tasks if outcome(t) not in ("passed", "skipped")]
    rest = [t for t in run.tasks if outcome(t) in ("passed", "skipped")]
    shown = (attention + rest)[:MAX_ROWS]
    if shown:
        lines += ["", "| Result | Task | Plugin | Duration | Notes |", "|---|---|---|---:|---|"]
        lines += [_row(t) for t in shown]
        if (hidden := len(run.tasks) - len(shown)) > 0:
            lines += ["", f"_…and {hidden} more task(s)._"]
    return "\n".join(lines) + "\n"


class MarkdownReporter(Reporter):
    """Writes (or with ``append=True`` appends) the summary to ``path``."""

    name = "markdown"

    def __init__(self, path: str | Path, *, append: bool = False, link: str | None = None) -> None:
        self.path = Path(path)
        self.append = append
        self.link = link

    def report(self, run: RunView) -> str:
        text = render(run, link=self.link)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a" if self.append else "w", encoding="utf-8") as f:
                f.write(text)
        except OSError as exc:
            raise ReporterError(f"cannot write {self.path}: {exc}") from exc
        return str(self.path)
