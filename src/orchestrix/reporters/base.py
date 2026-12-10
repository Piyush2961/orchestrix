"""What every reporter shares: turn a finished :class:`RunView` into some output."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from pathlib import Path
from typing import ClassVar

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.events import EventBus, RunCompleted


class ReporterError(Exception):
    """A reporter could not deliver its report (bad config, API error, unwritable path)."""


class Reporter(ABC):
    name: ClassVar[str]

    @abstractmethod
    def report(self, run: RunView) -> str:
        """Produce the report. Returns where it went (a path, a URL), for the user."""

    def attach(self, bus: EventBus) -> Callable[[], None]:
        """Report every run that completes on ``bus``. Returns a function that detaches."""
        return bus.subscribe(RunCompleted, lambda event: self.report(event.run))


class FileReporter(Reporter):
    """A reporter that renders the run to text and writes it to ``path``."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    @abstractmethod
    def render(self, run: RunView) -> str: ...

    def report(self, run: RunView) -> str:
        text = self.render(run)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(text, encoding="utf-8")
        except OSError as exc:
            raise ReporterError(f"cannot write {self.path}: {exc}") from exc
        return str(self.path)


# -- helpers shared by the renderers ---------------------------------------------------------

_ANSI = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])")


_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def strip_ansi(text: str) -> str:
    """Remove terminal colour/cursor escape sequences (tools often colour their output)."""
    return _ANSI.sub("", text)


def printable(text: str) -> str:
    """``strip_ansi``, and drop other control characters (keeping tabs and newlines)."""
    return _CONTROL.sub("", strip_ansi(text))


def task_label(task: TaskView) -> str:
    return task.name or task.plugin


def outcome(task: TaskView) -> str:
    """The task's state, with ``not run`` for tasks that never settled."""
    return task.state if task.settled else "not run"


def run_duration_s(run: RunView) -> float | None:
    s = run.status
    if s.finished_at is None:
        return None
    return max(0.0, (s.finished_at - s.created_at).total_seconds())


def summary_line(run: RunView) -> str:
    s = run.status
    parts = [f"{s.passed} passed"]
    for count, word in ((s.failed, "failed"), (s.errored, "errored"), (s.skipped, "skipped")):
        if count:
            parts.append(f"{count} {word}")
    if (pending := s.total - s.done) > 0:
        parts.append(f"{pending} not finished")
    return f"{', '.join(parts)} of {s.total}"


def format_metric(value: float) -> str:
    if value == int(value) and abs(value) < 1e15:
        return f"{int(value)}"
    return f"{value:.3g}" if abs(value) < 0.01 else f"{value:,.2f}"
