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
    #: The code revision under test (``orx run`` fills it from CI variables or ``git``).
    commit: str | None = Field(default=None, max_length=64)


class RunAccepted(BaseModel):
    run_id: str
    total: int
    warnings: list[str] = Field(default_factory=list)


class TaskView(BaseModel):
    task_id: str
    plugin: str
    name: str = ""
    tags: list[str] = Field(default_factory=list)
    stream_tag: str | None = None  # the tagged stream it was routed to (None: shared stream)
    state: TaskState = "queued"
    attempts: int = 0  # attempts reported so far
    last_status: TaskStatus | None = None  # of the latest attempt (why it's retrying)
    worker_id: str | None = None
    duration_ms: float | None = None
    error: str | None = None
    metrics: dict[str, float] = Field(default_factory=dict)
    labels: dict[str, str] = Field(default_factory=dict)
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
    commit: str | None = None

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
    #: How far the results stream has been written to long-term storage (Mongo/SQL), and
    #: whether the run's own row needs writing again (state changed since the last write).
    archive_cursor: str = "0"
    archive_dirty: bool = True

    @property
    def settled(self) -> bool:
        return self.status.done >= self.status.total

    @property
    def archived(self) -> bool:
        return not self.archive_dirty and not cursor_before(self.archive_cursor, self.cursor)

    @property
    def needs_following(self) -> bool:
        """Unsettled tasks, or results not yet in long-term storage."""
        return not self.settled or not self.archived


def cursor_before(a: str, b: str) -> bool:
    """Whether results-stream cursor ``a`` is earlier than ``b``.

    Works for Redis stream ids (``<ms>-<seq>``) and the in-memory queue's plain offsets.
    """

    def key(c: str) -> tuple[int, ...]:
        return tuple(int(part) for part in c.split("-"))

    return key(a) < key(b)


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
    storage: dict[str, bool] = Field(default_factory=dict)  # {"sql": True, "mongo": False}


# --------------------------------------------------------------------------- history (storage)


class RunHistory(BaseModel):
    """A run as stored in SQL."""

    run_id: str
    suite: str
    state: RunState
    commit: str | None
    total: int
    passed: int
    failed: int
    errored: int
    skipped: int
    created_at: datetime
    finished_at: datetime | None


class TaskHistory(BaseModel):
    """One task's final result in one run, newest first."""

    run_id: str
    task_id: str
    name: str
    plugin: str
    status: TaskStatus
    attempts: int
    duration_ms: float | None
    worker_id: str | None
    error: str | None
    commit: str | None
    run_created_at: datetime


class FlakyTask(BaseModel):
    """A task whose outcome isn't a function of the code: it both passed and failed recently,
    or needed a retry to pass."""

    suite: str
    name: str
    runs: int
    passed: int
    not_passed: int
    passed_on_retry: int
    flips: int  # status changes between consecutive runs, oldest to newest
    mixed_commits: list[str]  # commits on which it both passed and failed


class BenchmarkPoint(BaseModel):
    run_id: str
    task_id: str
    model: str
    provider: str
    batch_size: int
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    mean_ms: float | None
    throughput_ips: float | None
    commit: str | None
    created_at: datetime


class AttemptRecord(BaseModel):
    """One attempt of a task as stored raw in Mongo (``task_results``)."""

    run_id: str
    task_id: str
    name: str
    plugin: str
    attempt: int
    final: bool
    status: TaskStatus
    worker_id: str
    started_at: datetime
    finished_at: datetime
    duration_ms: float
    metrics: dict[str, float] = Field(default_factory=dict)
    labels: dict[str, str] = Field(default_factory=dict)
    error: str | None = None
    stdout_tail: str = ""
