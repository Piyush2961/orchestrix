"""SQL storage against a real SQLite file: migrations, idempotent writes and history queries."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection, inspect

from orchestrix.controller.planner import plan_suite
from orchestrix.controller.run_tracker import TrackedRun
from orchestrix.models import Suite, TaskResult, TaskStatus
from orchestrix.storage.migrate import current, downgrade_async, head, upgrade_async
from orchestrix.storage.sql import Base, SqlStorage, async_url

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def make_run(
    suite: dict[str, Any] | None = None,
    *,
    commit: str | None = None,
    created_at: datetime = T0,
    run_id: str = "",
) -> TrackedRun:
    s = Suite.model_validate(
        suite or {"name": "nightly", "tasks": [{"plugin": "shell", "name": "unit"}]}
    )
    rid = run_id or f"run{created_at.timestamp():.0f}"
    run = TrackedRun.create(rid, s, plan_suite(s, rid), commit=commit)
    run.record.status.created_at = created_at
    run.transition("running")
    return run


def result_for(
    run: TrackedRun,
    index: int = 0,
    status: TaskStatus = "passed",
    *,
    attempt: int = 0,
    final: bool = True,
    metrics: dict[str, float] | None = None,
    labels: dict[str, str] | None = None,
    worker: str = "w1",
) -> TaskResult:
    spec = run.record.specs[index]
    start = run.record.status.created_at + timedelta(seconds=1 + attempt)
    return TaskResult(
        task_id=spec.task_id,
        run_id=run.run_id,
        status=status,
        started_at=start,
        finished_at=start + timedelta(milliseconds=250),
        worker_id=worker,
        attempt=attempt,
        final=final,
        metrics=metrics or {},
        labels=labels or {},
        error=None if status == "passed" else f"{status} on attempt {attempt}",
    )


async def settle(sql: SqlStorage, run: TrackedRun, *results: TaskResult) -> None:
    for r in results:
        run.apply(r)
    await sql.write(run.record, list(results))


@pytest.fixture
def db_url(tmp_path: Path) -> str:
    return f"sqlite:///{tmp_path / 'orx.db'}"


@pytest.fixture
async def sql(db_url: str) -> AsyncIterator[SqlStorage]:
    storage = SqlStorage(db_url)
    yield storage
    await storage.close()


# --------------------------------------------------------------------------- migrations


def test_async_url_picks_async_drivers() -> None:
    assert async_url("sqlite:///x.db") == "sqlite+aiosqlite:///x.db"
    assert async_url("postgresql://u:p@h/db") == "postgresql+asyncpg://u:p@h/db"
    assert async_url("postgres://u:p@h/db") == "postgresql+asyncpg://u:p@h/db"
    assert async_url("sqlite+aiosqlite:///x.db") == "sqlite+aiosqlite:///x.db"
    with pytest.raises(ValueError, match="unsupported"):
        async_url("mysql://h/db")


async def test_migrations_build_exactly_the_models_schema(db_url: str) -> None:
    assert await current(db_url) is None
    await upgrade_async(db_url)
    assert await current(db_url) == head()

    storage = SqlStorage(db_url, auto_migrate=False)

    def diff(conn: Connection) -> list[Any]:
        diffs: list[Any] = compare_metadata(MigrationContext.configure(conn), Base.metadata)
        return diffs

    async with storage.engine.connect() as conn:
        assert await conn.run_sync(diff) == []  # no model change without a migration
    await storage.close()


async def test_downgrade_to_base_drops_the_tables(db_url: str) -> None:
    await upgrade_async(db_url)
    await downgrade_async(db_url, "base")
    assert await current(db_url) is None
    storage = SqlStorage(db_url, auto_migrate=False)
    async with storage.engine.connect() as conn:
        tables = await conn.run_sync(lambda c: inspect(c).get_table_names())
    await storage.close()
    assert set(tables) <= {"alembic_version"}


# --------------------------------------------------------------------------- writes


async def test_write_migrates_on_first_use_and_stores_run_and_final_results(
    sql: SqlStorage,
) -> None:
    run = make_run(
        {"name": "nightly", "tasks": [{"plugin": "shell", "name": "unit", "repeat": 2}]},
        commit="abc123",
    )
    await sql.write(run.record, [])  # the run row appears as soon as the run starts
    [stored] = await sql.recent_runs()
    assert stored.state == "running" and stored.total == 2 and stored.commit == "abc123"
    assert stored.created_at == T0  # timezone-aware UTC, even on SQLite

    await settle(sql, run, result_for(run, 0, "error", final=False))  # a retried attempt
    await settle(sql, run, result_for(run, 0, "passed", attempt=1), result_for(run, 1, "failed"))

    [stored] = await sql.recent_runs()
    assert (stored.state, stored.passed, stored.failed) == ("failed", 1, 1)
    assert stored.finished_at is not None
    history = await sql.task_history("nightly", "unit[1]")
    assert [(h.status, h.attempts, h.commit) for h in history] == [("passed", 2, "abc123")]


async def test_writes_are_idempotent_and_the_first_final_result_wins(sql: SqlStorage) -> None:
    run = make_run()
    first = result_for(run, 0, "failed", worker="w1")
    duplicate = result_for(run, 0, "passed", worker="w2")  # a late duplicate delivery
    await settle(sql, run, first)
    await sql.write(run.record, [first, duplicate])
    await sql.write(run.record, [duplicate, first])

    [h] = await sql.task_history("nightly", "unit")
    assert (h.status, h.worker_id) == ("failed", "w1")


async def test_run_view_rebuilds_a_finished_run_from_sql(sql: SqlStorage) -> None:
    run = make_run(
        {"name": "nightly", "tasks": [{"plugin": "shell", "name": "unit", "repeat": 2}]},
        commit="c1",
    )
    await settle(sql, run, result_for(run, 0, "passed"), result_for(run, 1, "timeout"))

    view = await sql.run_view(run.run_id)
    assert view is not None
    assert view.commit == "c1" and view.status.state == "failed" and view.status.errored == 1
    assert sorted((t.name, t.state) for t in view.tasks) == [
        ("unit[1]", "passed"),
        ("unit[2]", "timeout"),
    ]
    assert await sql.run_view("nope") is None


# --------------------------------------------------------------------------- history


async def test_flaky_finds_mixed_outcomes_and_passes_on_retry(sql: SqlStorage) -> None:
    suite = {
        "name": "nightly",
        "tasks": [
            {"plugin": "shell", "name": "stable"},
            {"plugin": "shell", "name": "broken"},
            {"plugin": "shell", "name": "flaky"},
            {"plugin": "shell", "name": "needs-retry"},
        ],
    }
    outcomes: list[tuple[str, list[tuple[TaskStatus, int]]]] = [
        ("c1", [("passed", 0), ("failed", 0), ("passed", 0), ("passed", 0)]),
        ("c1", [("passed", 0), ("failed", 0), ("failed", 0), ("passed", 1)]),
        ("c2", [("passed", 0), ("failed", 0), ("passed", 0), ("passed", 0)]),
    ]
    for i, (commit, statuses) in enumerate(outcomes):
        run = make_run(suite, commit=commit, created_at=T0 + timedelta(hours=i))
        await settle(
            sql,
            run,
            *(
                result_for(run, n, status, attempt=attempt)
                for n, (status, attempt) in enumerate(statuses)
            ),
        )

    flaky = {f.name: f for f in await sql.flaky(suite="nightly")}
    assert set(flaky) == {"flaky", "needs-retry"}  # not "stable", not consistently "broken"
    f = flaky["flaky"]
    assert (f.runs, f.passed, f.not_passed, f.flips, f.mixed_commits) == (3, 2, 1, 2, ["c1"])
    r = flaky["needs-retry"]
    assert (r.passed_on_retry, r.flips, r.mixed_commits) == (1, 0, [])


async def test_flaky_only_looks_at_the_last_window_runs_and_ignores_skips(
    sql: SqlStorage,
) -> None:
    for i, status in enumerate(["failed", "passed", "skipped", "passed", "passed"]):
        run = make_run(created_at=T0 + timedelta(hours=i))
        await settle(sql, run, result_for(run, 0, status))  # type: ignore[arg-type]

    assert [f.name for f in await sql.flaky(window=5)] == ["unit"]
    assert await sql.flaky(window=4) == []  # the old failure is out of the window


async def test_benchmark_trend_from_metrics(sql: SqlStorage) -> None:
    suite = {
        "name": "onnx",
        "tasks": [{"plugin": "onnx_benchmark", "params": {"model": "models/squeezenet.onnx"}}],
    }
    for i, provider in enumerate(["DmlExecutionProvider", "CPUExecutionProvider"] * 2):
        run = make_run(suite, created_at=T0 + timedelta(days=i), commit=f"c{i}")
        metrics = {
            "bs1.p50_ms": 1.0 + i,
            "bs1.p95_ms": 2.0 + i,
            "bs8.p50_ms": 5.0 + i,
            "bs8.p95_ms": 9.0 + i,
            "bs8.throughput_ips": 800.0,
        }
        await settle(sql, run, result_for(run, metrics=metrics, labels={"provider": provider}))

    trend = await sql.benchmark_trend("squeezenet", provider="DmlExecutionProvider", batch_size=8)
    assert [(p.p95_ms, p.commit) for p in trend] == [(11.0, "c2"), (9.0, "c0")]  # newest first
    assert trend[0].throughput_ips == 800.0
    assert len(await sql.benchmark_trend("squeezenet")) == 8
    assert len(await sql.benchmark_trend("squeezenet", limit=3)) == 3
    assert await sql.benchmark_trend("resnet") == []


async def test_ping(sql: SqlStorage, tmp_path: Path) -> None:
    assert await sql.ping()
    unreachable = SqlStorage("postgresql://u:p@127.0.0.1:1/none", auto_migrate=False)
    assert not await unreachable.ping()
    await unreachable.close()
