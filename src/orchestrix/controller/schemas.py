"""Request/response bodies of the controller API (shared with the ``orx`` client)."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from orchestrix.models import RunState, RunStatus, ShardingStrategy, Suite, TaskSpec, TaskStatus

#: ``queued`` until a worker reports; ``retrying`` between attempts; then the final status.
TaskState = Literal["queued", "retrying", "passed", "failed", "error", "timeout", "skipped"]


class SubmitRun(BaseModel):
    suite: Suite


class RunAccepted(BaseModel):
    run_id: str
    total: int
    warnings: list[str] = Field(default_factory=list)


class TaskView(BaseModel):
    task_id: str
    plugin: str
    tags: list[str] = Field(default_factory=list)
    stream_tag: str | None = None  # the tagged stream it was routed to (None: shared stream)
    state: TaskState = "queued"
    attempts: int = 0  # attempts reported so far
    last_status: TaskStatus | None = None  # of the latest attempt (why it's retrying)
    worker_id: str | None = None
    duration_ms: float | None = None
    error: str | None = None
    metrics: dict[str, float] = Field(default_factory=dict)
    stdout_tail: str = ""

    @property
    def settled(self) -> bool:
        return self.state not in ("queued", "retrying")


class RunView(BaseModel):
    """Everything ``orx status`` / ``orx report`` show about a run."""

    suite_name: str
    sharding: ShardingStrategy
    status: RunStatus
    tasks: list[TaskView]

    @property
    def run_id(self) -> str:
        return self.status.run_id

    @property
    def ok(self) -> bool:
        return self.status.failed == 0 and self.status.errored == 0


class RunRecord(RunView):
    """What the controller persists: the view, the specs (to re-enqueue a run interrupted while
    enqueueing) and how far it has read the run's results stream."""

    specs: list[TaskSpec] = Field(default_factory=list)
    cursor: str = "0"


class RunSummary(BaseModel):
    run_id: str
    suite_name: str
    state: RunState
    total: int
    done: int
    created_at: datetime
    finished_at: datetime | None = None

    @classmethod
    def of(cls, run: RunView) -> RunSummary:
        s = run.status
        return cls(
            run_id=s.run_id,
            suite_name=run.suite_name,
            state=s.state,
            total=s.total,
            done=s.done,
            created_at=s.created_at,
            finished_at=s.finished_at,
        )


class WorkersView(BaseModel):
    workers: list[str]


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    queue: bool
    active_runs: int
