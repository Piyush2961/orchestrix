"""Plugin contract.

``BasePlugin.execute`` is a Template Method: it always validates params, then calls
``setup -> run -> teardown`` and converts the outcome (or any exception) into a ``TaskResult``.
Concrete plugins only fill in ``run`` (and optionally ``setup``/``teardown``).
"""

from __future__ import annotations

import logging
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from orchestrix.models import TaskResult, TaskSpec, TaskStatus


@dataclass(frozen=True)
class PluginContext:
    """Everything a plugin may need to know about where and how it is running."""

    run_id: str
    task_id: str
    worker_id: str
    attempt: int = 0
    timeout_s: float = 300
    workdir: Path = field(default_factory=Path.cwd)
    logger: logging.Logger = field(default_factory=lambda: logging.getLogger("orchestrix.plugin"))

    @classmethod
    def for_task(cls, spec: TaskSpec, worker_id: str, workdir: Path | None = None) -> PluginContext:
        return cls(
            run_id=spec.run_id,
            task_id=spec.task_id,
            worker_id=worker_id,
            attempt=spec.attempt,
            timeout_s=spec.timeout_s,
            workdir=workdir or Path.cwd(),
            logger=logging.getLogger(f"orchestrix.plugin.{spec.plugin}"),
        )


class PluginOutcome(BaseModel):
    """What a plugin's ``run`` returns; the base class adds ids and timing."""

    model_config = ConfigDict(extra="forbid")

    status: TaskStatus
    metrics: dict[str, float] = Field(default_factory=dict)
    labels: dict[str, str] = Field(default_factory=dict)
    stdout_tail: str = ""
    error: str | None = None


class BasePlugin[P: BaseModel](ABC):
    """Base class for all plugins. ``P`` is the plugin's own pydantic params model."""

    name: ClassVar[str]
    ParamsModel: type[P]

    def __init__(self, ctx: PluginContext) -> None:
        self.ctx = ctx
        self.log = ctx.logger

    # ----------------------------------------------------------------- hooks

    def setup(self) -> None:  # noqa: B027 - optional hook, intentionally empty
        """Optional: acquire resources before ``run``."""

    @abstractmethod
    def run(self, params: P) -> PluginOutcome:
        """Do the work. Raise on unexpected problems; return ``failed`` for genuine failures."""

    def teardown(self) -> None:  # noqa: B027 - optional hook, intentionally empty
        """Optional: release resources. Always called once ``setup`` has been attempted."""

    # ------------------------------------------------------- template method

    @classmethod
    def parse_params(cls, raw: dict[str, object]) -> P:
        return cls.ParamsModel.model_validate(raw)

    def execute(self, raw_params: dict[str, object]) -> TaskResult:
        started = datetime.now(UTC)
        try:
            params = self.parse_params(raw_params)
        except ValidationError as exc:
            return self._result(
                started, PluginOutcome(status="error", error=f"invalid params: {exc}")
            )

        try:
            try:
                self.setup()
                outcome = self.run(params)
            finally:
                self.teardown()
        except Exception as exc:
            self.log.exception("plugin %s crashed", self.name)
            outcome = PluginOutcome(
                status="error",
                error=f"{type(exc).__name__}: {exc}",
                stdout_tail=tail(traceback.format_exc()),
            )
        return self._result(started, outcome)

    def _result(self, started: datetime, outcome: PluginOutcome) -> TaskResult:
        return TaskResult(
            task_id=self.ctx.task_id,
            run_id=self.ctx.run_id,
            worker_id=self.ctx.worker_id,
            attempt=self.ctx.attempt,
            started_at=started,
            finished_at=datetime.now(UTC),
            **outcome.model_dump(),
        )


TAIL_CHARS = 4000


def tail(text: str, limit: int = TAIL_CHARS) -> str:
    """Keep the last ``limit`` characters: the end of the output is where failures show up."""
    return text if len(text) <= limit else "...[truncated]...\n" + text[-limit:]
