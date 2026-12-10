"""A small synchronous publish/subscribe bus (the Observer pattern).

The pieces that run work (the local runner, the worker agent, the controller's run tracker,
the CLI) *publish* events; the pieces that react to them (reporters, console printers)
*subscribe*, without either side knowing about the other::

    bus = EventBus()
    bus.subscribe(RunCompleted, lambda e: JUnitReporter("reports/junit.xml").report(e.run))
    bus.emit(RunCompleted(run=view))

Handlers are plain functions called in subscription order. A handler that raises doesn't stop
the others or the publisher: the error goes to ``on_error`` (by default, the log). Async code
calls :meth:`EventBus.emit_async`, which runs the handlers in a worker thread so slow ones (a
GitHub API call, say) don't block the event loop.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from orchestrix.controller.schemas import RunView
from orchestrix.models import TaskResult, TaskSpec

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RunStarted:
    run_id: str
    suite_name: str
    total: int
    commit: str | None = None


@dataclass(frozen=True)
class TaskStarted:
    spec: TaskSpec
    worker_id: str


@dataclass(frozen=True)
class TaskFinished:
    """One attempt finished. ``result.final`` is False when another attempt will follow."""

    spec: TaskSpec | None  # None where only the result is known (the controller)
    result: TaskResult
    name: str = ""
    plugin: str = ""


@dataclass(frozen=True)
class RunCompleted:
    """Every task of the run has its final result (or the run was cancelled and drained)."""

    run: RunView


Event = RunStarted | TaskStarted | TaskFinished | RunCompleted
E = TypeVar("E", RunStarted, TaskStarted, TaskFinished, RunCompleted)
Handler = Callable[[Any], object]
ErrorHandler = Callable[[Any, Handler, Exception], None]


def _log_error(event: Any, handler: Handler, exc: Exception) -> None:
    name = getattr(handler, "__qualname__", repr(handler))
    log.error("%s handler %s failed: %s", type(event).__name__, name, exc, exc_info=exc)


class EventBus:
    def __init__(self, *, on_error: ErrorHandler | None = None) -> None:
        self._handlers: dict[type[Any], list[Handler]] = defaultdict(list)
        self._lock = threading.Lock()
        self.on_error = on_error or _log_error

    def subscribe(self, event_type: type[E], handler: Callable[[E], object]) -> Callable[[], None]:
        """Call ``handler`` for every ``event_type`` event. Returns a function that unsubscribes."""
        with self._lock:
            self._handlers[event_type].append(handler)

        def unsubscribe() -> None:
            with self._lock:
                handlers = self._handlers[event_type]
                if handler in handlers:
                    handlers.remove(handler)

        return unsubscribe

    def has_subscribers(self, event_type: type[Any]) -> bool:
        return bool(self._handlers.get(event_type))

    def emit(self, event: Event) -> None:
        with self._lock:
            handlers = list(self._handlers.get(type(event), ()))
        for handler in handlers:
            try:
                handler(event)
            except Exception as exc:
                self.on_error(event, handler, exc)

    async def emit_async(self, event: Event) -> None:
        if self.has_subscribers(type(event)):
            await asyncio.to_thread(self.emit, event)
