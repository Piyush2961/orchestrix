"""SQL storage (SQLAlchemy 2.0, async): run and task summaries, and benchmark history.

Tables (schema managed by Alembic, see ``storage/migrations`` and ``orx db upgrade``)::

    runs(id, suite, state, sharding, commit, total, passed, failed, errored, skipped,
         created_at, finished_at)
    tasks(id, run_id -> runs, name, plugin, status, attempt, duration_ms, worker_id, error,
          tags, started_at, finished_at)
    benchmarks(id, task_id -> tasks, model, provider, batch_size, p50_ms, p95_ms, p99_ms,
               mean_ms, throughput_ips, created_at)

``tasks`` holds each task's *final* result; every attempt, with its raw output, is in Mongo.
SQL is for the questions that need joins and history: "which tests are flaky", "p95 latency
of squeezenet on DirectML over the last 30 runs".

The repositories hide SQLAlchemy from the rest of the code; :class:`SqlStorage` is the
:class:`~orchestrix.storage.base.ResultSink` the controller writes through, plus read helpers
for the API. SQLite (``aiosqlite``) for local use, PostgreSQL (``asyncpg``) for real ones.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from itertools import pairwise
from typing import Any

from sqlalchemy import (
    JSON,
    DateTime,
    Dialect,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Text,
    TypeDecorator,
    UniqueConstraint,
    func,
    select,
    text,
)
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from orchestrix.controller.schemas import (
    BenchmarkPoint,
    FlakyTask,
    RunHistory,
    RunRecord,
    RunView,
    TaskHistory,
    TaskView,
)
from orchestrix.models import RunStatus, ShardingStrategy, TaskResult
from orchestrix.storage import benchmarks
from orchestrix.storage.base import ResultSink

log = logging.getLogger(__name__)

ERROR_CHARS = 2000

_ASYNC_DRIVERS = {
    "sqlite": "sqlite+aiosqlite",
    "postgresql": "postgresql+asyncpg",
    "postgres": "postgresql+asyncpg",
}


def async_url(url: str) -> str:
    """``sqlite:///x.db`` -> ``sqlite+aiosqlite:///x.db``; ``postgresql://`` -> ``+asyncpg``.

    URLs that already name a driver are returned unchanged.
    """
    u = make_url(url)
    if "+" not in u.drivername:
        if (driver := _ASYNC_DRIVERS.get(u.drivername)) is None:
            raise ValueError(
                f"unsupported SQL database {u.drivername!r}: use sqlite:// or postgresql://"
            )
        u = u.set(drivername=driver)
    return u.render_as_string(hide_password=False)


class UTCDateTime(TypeDecorator[datetime]):
    """Timezone-aware UTC datetimes on every backend (SQLite has no timezone support)."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        value = value.astimezone(UTC)
        return value.replace(tzinfo=None) if dialect.name == "sqlite" else value

    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "ix": "ix_%(table_name)s_%(column_0_N_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        }
    )


class RunRow(Base):
    __tablename__ = "runs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    suite: Mapped[str] = mapped_column(String(200), index=True)
    state: Mapped[str] = mapped_column(String(16))
    sharding: Mapped[str] = mapped_column(String(16))
    commit: Mapped[str | None] = mapped_column(String(64), index=True)
    total: Mapped[int] = mapped_column(Integer)
    passed: Mapped[int] = mapped_column(Integer)
    failed: Mapped[int] = mapped_column(Integer)
    errored: Mapped[int] = mapped_column(Integer)
    skipped: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, index=True)
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime)


class TaskRow(Base):
    __tablename__ = "tasks"
    __table_args__ = (
        Index(None, "run_id", "status"),
        Index(None, "name", "run_id"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("runs.id", ondelete="CASCADE"))
    name: Mapped[str] = mapped_column(String(200))
    plugin: Mapped[str] = mapped_column(String(100))
    status: Mapped[str] = mapped_column(String(16))
    attempt: Mapped[int] = mapped_column(Integer)  # of the final result (0 = first try)
    duration_ms: Mapped[float] = mapped_column(Float)
    worker_id: Mapped[str] = mapped_column(String(200))
    error: Mapped[str | None] = mapped_column(Text)
    tags: Mapped[list[str]] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime)
    finished_at: Mapped[datetime] = mapped_column(UTCDateTime)


class BenchmarkRow(Base):
    __tablename__ = "benchmarks"
    __table_args__ = (
        UniqueConstraint("task_id", "batch_size"),
        Index(None, "model", "provider", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_id: Mapped[str] = mapped_column(ForeignKey("tasks.id", ondelete="CASCADE"))
    model: Mapped[str] = mapped_column(String(200))
    provider: Mapped[str] = mapped_column(String(100))
    batch_size: Mapped[int] = mapped_column(Integer)
    p50_ms: Mapped[float | None] = mapped_column(Float)
    p95_ms: Mapped[float | None] = mapped_column(Float)
    p99_ms: Mapped[float | None] = mapped_column(Float)
    mean_ms: Mapped[float | None] = mapped_column(Float)
    throughput_ips: Mapped[float | None] = mapped_column(Float)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime)


def _insert(session: AsyncSession, table: type[Base]) -> Any:
    """A dialect ``INSERT`` that supports ``ON CONFLICT`` (SQLite and PostgreSQL both do)."""
    name = session.get_bind().dialect.name
    if name == "postgresql":
        return postgresql.insert(table)
    if name == "sqlite":
        return sqlite.insert(table)
    raise NotImplementedError(f"upserts are not implemented for {name}")


# --------------------------------------------------------------------------- repositories


class RunRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def upsert(self, run: RunRecord) -> None:
        """Insert the run, or overwrite it with this newer snapshot."""
        s = run.status
        values = {
            "suite": run.suite_name,
            "state": s.state,
            "sharding": str(run.sharding),
            "commit": run.commit,
            "total": s.total,
            "passed": s.passed,
            "failed": s.failed,
            "errored": s.errored,
            "skipped": s.skipped,
            "finished_at": s.finished_at,
        }
        stmt = _insert(self.session, RunRow).values(id=s.run_id, created_at=s.created_at, **values)
        await self.session.execute(stmt.on_conflict_do_update(index_elements=["id"], set_=values))

    async def get(self, run_id: str) -> RunHistory | None:
        row = await self.session.get(RunRow, run_id)
        return _run_history(row) if row else None

    async def view(self, run_id: str) -> RunView | None:
        """The run with its tasks' final results, shaped like the controller's live view."""
        row = await self.session.get(RunRow, run_id)
        if row is None:
            return None
        tasks = await self.session.scalars(
            select(TaskRow).where(TaskRow.run_id == run_id).order_by(TaskRow.started_at)
        )
        return RunView(
            suite_name=row.suite,
            sharding=ShardingStrategy(row.sharding),
            commit=row.commit,
            status=RunStatus(
                run_id=row.id,
                state=row.state,
                total=row.total,
                passed=row.passed,
                failed=row.failed,
                errored=row.errored,
                skipped=row.skipped,
                created_at=row.created_at,
                finished_at=row.finished_at,
            ),
            tasks=[
                TaskView(
                    task_id=t.id,
                    plugin=t.plugin,
                    name=t.name,
                    tags=t.tags,
                    state=t.status,
                    attempts=t.attempt + 1,
                    last_status=t.status,
                    worker_id=t.worker_id,
                    duration_ms=t.duration_ms,
                    error=t.error,
                )
                for t in tasks
            ],
        )

    async def recent(self, *, suite: str | None = None, limit: int = 20) -> list[RunHistory]:
        query = select(RunRow).order_by(RunRow.created_at.desc()).limit(limit)
        if suite:
            query = query.where(RunRow.suite == suite)
        return [_run_history(r) for r in await self.session.scalars(query)]


class TaskRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add_finals(self, rows: list[dict[str, Any]]) -> None:
        """Insert final results; a task that already has one keeps it (the first final wins)."""
        if rows:
            stmt = _insert(self.session, TaskRow).values(rows)
            await self.session.execute(stmt.on_conflict_do_nothing(index_elements=["id"]))

    async def history(self, suite: str, name: str, *, limit: int = 20) -> list[TaskHistory]:
        query = (
            select(TaskRow, RunRow.commit, RunRow.created_at)
            .join(RunRow, TaskRow.run_id == RunRow.id)
            .where(RunRow.suite == suite, TaskRow.name == name)
            .order_by(RunRow.created_at.desc())
            .limit(limit)
        )
        return [
            TaskHistory(
                run_id=t.run_id,
                task_id=t.id,
                name=t.name,
                plugin=t.plugin,
                status=t.status,
                attempts=t.attempt + 1,
                duration_ms=t.duration_ms,
                worker_id=t.worker_id,
                error=t.error,
                commit=commit,
                run_created_at=created,
            )
            for t, commit, created in await self.session.execute(query)
        ]

    async def flaky(self, *, suite: str | None = None, window: int = 20) -> list[FlakyTask]:
        """Tasks that both passed and failed in their suite's last ``window`` runs, or that
        passed only after a retry. Skipped tasks don't count either way."""
        recent = select(
            RunRow.id,
            RunRow.suite,
            RunRow.commit,
            RunRow.created_at,
            func.row_number()
            .over(partition_by=RunRow.suite, order_by=RunRow.created_at.desc())
            .label("rn"),
        ).where(RunRow.state.in_(("completed", "failed")))
        if suite:
            recent = recent.where(RunRow.suite == suite)
        runs = recent.subquery()
        query = (
            select(runs.c.suite, TaskRow.name, TaskRow.status, TaskRow.attempt, runs.c.commit)
            .join(runs, TaskRow.run_id == runs.c.id)
            .where(runs.c.rn <= window, TaskRow.status != "skipped")
            .order_by(runs.c.suite, TaskRow.name, runs.c.created_at)
        )
        series: dict[tuple[str, str], list[tuple[str, int, str | None]]] = defaultdict(list)
        for suite_name, name, status, attempt, commit in (await self.session.execute(query)).all():
            series[(suite_name, name)].append((status, attempt, commit))

        flaky: list[FlakyTask] = []
        for (suite_name, name), points in series.items():
            ok = [status == "passed" for status, _, _ in points]
            passed_on_retry = sum(
                1 for status, attempt, _ in points if status == "passed" and attempt
            )
            by_commit: dict[str, set[bool]] = defaultdict(set)
            for (_, _, commit), passed in zip(points, ok, strict=True):
                if commit:
                    by_commit[commit].add(passed)
            if (all(ok) and not passed_on_retry) or not any(ok):
                continue
            flaky.append(
                FlakyTask(
                    suite=suite_name,
                    name=name,
                    runs=len(points),
                    passed=sum(ok),
                    not_passed=len(ok) - sum(ok),
                    passed_on_retry=passed_on_retry,
                    flips=sum(1 for a, b in pairwise(ok) if a != b),
                    mixed_commits=sorted(c for c, seen in by_commit.items() if len(seen) == 2),
                )
            )
        flaky.sort(key=lambda f: (-f.flips, -f.not_passed, f.suite, f.name))
        return flaky


class BenchmarkRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, rows: list[dict[str, Any]]) -> None:
        if rows:
            stmt = _insert(self.session, BenchmarkRow).values(rows)
            await self.session.execute(
                stmt.on_conflict_do_nothing(index_elements=["task_id", "batch_size"])
            )

    async def trend(
        self,
        model: str,
        *,
        provider: str | None = None,
        batch_size: int | None = None,
        limit: int = 30,
    ) -> list[BenchmarkPoint]:
        """The latest ``limit`` measurements of ``model``, newest first."""
        query = (
            select(BenchmarkRow, TaskRow.run_id, RunRow.commit)
            .join(TaskRow, BenchmarkRow.task_id == TaskRow.id)
            .join(RunRow, TaskRow.run_id == RunRow.id)
            .where(BenchmarkRow.model == model)
            .order_by(BenchmarkRow.created_at.desc(), BenchmarkRow.id.desc())
            .limit(limit)
        )
        if provider:
            query = query.where(BenchmarkRow.provider == provider)
        if batch_size is not None:
            query = query.where(BenchmarkRow.batch_size == batch_size)
        return [
            BenchmarkPoint(
                run_id=run_id,
                task_id=b.task_id,
                model=b.model,
                provider=b.provider,
                batch_size=b.batch_size,
                p50_ms=b.p50_ms,
                p95_ms=b.p95_ms,
                p99_ms=b.p99_ms,
                mean_ms=b.mean_ms,
                throughput_ips=b.throughput_ips,
                commit=commit,
                created_at=b.created_at,
            )
            for b, run_id, commit in await self.session.execute(query)
        ]


def _run_history(row: RunRow) -> RunHistory:
    return RunHistory(
        run_id=row.id,
        suite=row.suite,
        state=row.state,
        commit=row.commit,
        total=row.total,
        passed=row.passed,
        failed=row.failed,
        errored=row.errored,
        skipped=row.skipped,
        created_at=row.created_at,
        finished_at=row.finished_at,
    )


# --------------------------------------------------------------------------- the sink


class SqlStorage(ResultSink):
    name = "sql"

    def __init__(self, url: str, *, auto_migrate: bool = True) -> None:
        self.url = async_url(url)
        self.auto_migrate = auto_migrate
        self.engine = create_async_engine(self.url, pool_pre_ping=True)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self._migrated = False
        self._migrate_lock = asyncio.Lock()

    async def migrate(self) -> None:
        """Bring the schema to the latest Alembic revision (runs once per process)."""
        from orchestrix.storage.migrate import upgrade_async

        async with self._migrate_lock:
            if not self._migrated:
                await upgrade_async(self.url)
                self._migrated = True

    async def _ready(self) -> None:
        if self.auto_migrate and not self._migrated:
            await self.migrate()

    async def write(self, run: RunRecord, results: Sequence[TaskResult]) -> None:
        await self._ready()
        views = {t.task_id: t for t in run.tasks}
        specs = {s.task_id: s for s in run.specs}
        tasks: list[dict[str, Any]] = []
        bench: list[dict[str, Any]] = []
        seen: set[str] = set()  # a multi-row INSERT can't conflict with itself on PostgreSQL
        for r in results:
            if not r.final or r.task_id in seen or (view := views.get(r.task_id)) is None:
                continue
            seen.add(r.task_id)
            tasks.append(
                {
                    "id": r.task_id,
                    "run_id": r.run_id,
                    "name": view.name or view.plugin,
                    "plugin": view.plugin,
                    "status": r.status,
                    "attempt": r.attempt,
                    "duration_ms": r.duration_ms,
                    "worker_id": r.worker_id,
                    "error": r.error[:ERROR_CHARS] if r.error else None,
                    "tags": list(view.tags),
                    "started_at": r.started_at,
                    "finished_at": r.finished_at,
                }
            )
            params = specs[r.task_id].params if r.task_id in specs else {}
            for b in benchmarks.extract(r, params, view.plugin):
                bench.append({"task_id": r.task_id, "created_at": r.finished_at, **vars(b)})
        async with self.sessions.begin() as session:
            await RunRepository(session).upsert(run)
            await TaskRepository(session).add_finals(tasks)
            await BenchmarkRepository(session).add(bench)

    async def ping(self) -> bool:
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        except Exception:
            return False
        return True

    async def close(self) -> None:
        await self.engine.dispose()

    # -- reads (the API's history endpoints) ----------------------------------------------------

    async def recent_runs(self, *, suite: str | None = None, limit: int = 20) -> list[RunHistory]:
        await self._ready()
        async with self.sessions() as session:
            return await RunRepository(session).recent(suite=suite, limit=limit)

    async def run(self, run_id: str) -> RunHistory | None:
        await self._ready()
        async with self.sessions() as session:
            return await RunRepository(session).get(run_id)

    async def run_view(self, run_id: str) -> RunView | None:
        await self._ready()
        async with self.sessions() as session:
            return await RunRepository(session).view(run_id)

    async def task_history(self, suite: str, name: str, *, limit: int = 20) -> list[TaskHistory]:
        await self._ready()
        async with self.sessions() as session:
            return await TaskRepository(session).history(suite, name, limit=limit)

    async def flaky(self, *, suite: str | None = None, window: int = 20) -> list[FlakyTask]:
        await self._ready()
        async with self.sessions() as session:
            return await TaskRepository(session).flaky(suite=suite, window=window)

    async def benchmark_trend(
        self,
        model: str,
        *,
        provider: str | None = None,
        batch_size: int | None = None,
        limit: int = 30,
    ) -> list[BenchmarkPoint]:
        await self._ready()
        async with self.sessions() as session:
            return await BenchmarkRepository(session).trend(
                model, provider=provider, batch_size=batch_size, limit=limit
            )
