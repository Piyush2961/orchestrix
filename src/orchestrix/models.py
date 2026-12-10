"""Core data models shared by the controller, queue, workers and reporters."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

TaskStatus = Literal["passed", "failed", "error", "timeout", "skipped"]
RunState = Literal["pending", "running", "completed", "failed", "cancelled"]

#: Statuses that are worth retrying (infrastructure problems, not real test failures).
RETRYABLE_STATUSES: frozenset[str] = frozenset({"error", "timeout"})


def _new_id() -> str:
    return uuid.uuid4().hex


def _utcnow() -> datetime:
    return datetime.now(UTC)


class ShardingStrategy(StrEnum):
    BY_TASK = "by_task"
    ROUND_ROBIN = "round_robin"
    BY_TAG = "by_tag"


class TaskSpec(BaseModel):
    """A single unit of work, serialised onto the queue."""

    model_config = ConfigDict(extra="forbid")

    task_id: str = Field(default_factory=_new_id)
    run_id: str
    plugin: str
    #: Stable identity of the task across runs of a suite (history, flaky detection, reports).
    name: str = ""
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_s: int = Field(default=300, gt=0)
    max_retries: int = Field(default=2, ge=0)
    attempt: int = Field(default=0, ge=0)
    tags: list[str] = Field(default_factory=list)

    def can_retry(self) -> bool:
        return self.attempt < self.max_retries

    def next_attempt(self) -> TaskSpec:
        """Return a copy of this spec for the next retry attempt."""
        return self.model_copy(update={"attempt": self.attempt + 1})


class TaskResult(BaseModel):
    """Outcome of executing one attempt of a task."""

    task_id: str
    run_id: str
    status: TaskStatus
    started_at: datetime
    finished_at: datetime
    worker_id: str
    attempt: int = 0
    metrics: dict[str, float] = Field(default_factory=dict)
    #: String facts about the run, e.g. ``provider``, ``model``, ``os`` (metrics are numbers).
    labels: dict[str, str] = Field(default_factory=dict)
    stdout_tail: str = ""
    error: str | None = None
    #: False when the worker scheduled another attempt; only a final result settles a task.
    final: bool = True

    @model_validator(mode="after")
    def _check_times(self) -> Self:
        if self.finished_at < self.started_at:
            raise ValueError("finished_at must not be before started_at")
        return self

    @property
    def duration_ms(self) -> float:
        return (self.finished_at - self.started_at).total_seconds() * 1000

    @property
    def is_retryable(self) -> bool:
        return self.status in RETRYABLE_STATUSES

    @classmethod
    def for_spec(
        cls,
        spec: TaskSpec,
        *,
        status: TaskStatus,
        worker_id: str,
        error: str | None = None,
        started_at: datetime | None = None,
        stdout_tail: str = "",
    ) -> TaskResult:
        """Build a result for ``spec`` without running a plugin (errors, kills, timeouts)."""
        now = datetime.now(UTC)
        return cls(
            task_id=spec.task_id,
            run_id=spec.run_id,
            status=status,
            started_at=started_at or now,
            finished_at=now,
            worker_id=worker_id,
            attempt=spec.attempt,
            error=error,
            stdout_tail=stdout_tail,
        )


class RunStatus(BaseModel):
    """Aggregated progress of a run."""

    run_id: str
    state: RunState = "pending"
    total: int = Field(default=0, ge=0)
    passed: int = Field(default=0, ge=0)
    failed: int = Field(default=0, ge=0)
    errored: int = Field(default=0, ge=0)
    skipped: int = Field(default=0, ge=0)
    created_at: datetime = Field(default_factory=_utcnow)
    finished_at: datetime | None = None

    @property
    def done(self) -> int:
        return self.passed + self.failed + self.errored + self.skipped

    @property
    def is_finished(self) -> bool:
        return self.state in ("completed", "failed", "cancelled")

    def record(self, result: TaskResult) -> None:
        """Fold a final task result into the counters."""
        match result.status:
            case "passed":
                self.passed += 1
            case "failed":
                self.failed += 1
            case "error" | "timeout":
                self.errored += 1
            case "skipped":
                self.skipped += 1


# --------------------------------------------------------------------------- suite file


class TaskDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid")

    timeout_s: int = Field(default=300, gt=0)
    max_retries: int = Field(default=2, ge=0)
    tags: list[str] = Field(default_factory=list)


class SuiteTask(BaseModel):
    """A task as written in a suite YAML; fields left unset fall back to suite defaults."""

    model_config = ConfigDict(extra="forbid")

    plugin: str = Field(min_length=1)
    #: Defaults to ``<plugin>-<position>``; repeats get ``[1]``, ``[2]``, ... appended.
    name: str | None = Field(default=None, min_length=1, max_length=150)
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_s: int | None = Field(default=None, gt=0)
    max_retries: int | None = Field(default=None, ge=0)
    tags: list[str] | None = None
    repeat: int = Field(default=1, ge=1, description="Expand into N identical tasks")


class Suite(BaseModel):
    """A suite file: a named list of tasks plus defaults and a sharding strategy."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    sharding: ShardingStrategy = ShardingStrategy.BY_TASK
    defaults: TaskDefaults = Field(default_factory=TaskDefaults)
    tasks: list[SuiteTask] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_names(self) -> Self:
        seen: set[str] = set()
        for name in self.task_names():
            if name in seen:
                raise ValueError(f"duplicate task name {name!r}; task names must be unique")
            seen.add(name)
        return self

    def task_names(self) -> list[str]:
        """The base name of each suite entry (before repeat suffixes)."""
        return [t.name or f"{t.plugin}-{i}" for i, t in enumerate(self.tasks, start=1)]

    @classmethod
    def from_yaml(cls, path: str | Path) -> Suite:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"{path}: suite file must be a YAML mapping")
        return cls.model_validate(data)

    def to_task_groups(self, run_id: str) -> list[list[TaskSpec]]:
        """Expand each suite task into its ``repeat`` concrete TaskSpecs, applying defaults."""
        groups: list[list[TaskSpec]] = []
        for task, name in zip(self.tasks, self.task_names(), strict=True):
            groups.append(
                [
                    TaskSpec(
                        run_id=run_id,
                        plugin=task.plugin,
                        name=f"{name}[{r}]" if task.repeat > 1 else name,
                        params=dict(task.params),
                        timeout_s=task.timeout_s or self.defaults.timeout_s,
                        max_retries=(
                            task.max_retries
                            if task.max_retries is not None
                            else self.defaults.max_retries
                        ),
                        tags=list(task.tags if task.tags is not None else self.defaults.tags),
                    )
                    for r in range(1, task.repeat + 1)
                ]
            )
        return groups

    def to_task_specs(self, run_id: str) -> list[TaskSpec]:
        """Expand suite tasks into concrete TaskSpecs, in suite order."""
        return [spec for group in self.to_task_groups(run_id) for spec in group]
