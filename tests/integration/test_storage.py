"""Long-term storage against real PostgreSQL and MongoDB, and end to end through the controller."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection

from orchestrix.storage.migrate import current, head, upgrade_async
from orchestrix.storage.mongo import LOG_CHUNK_CHARS, MongoStorage
from orchestrix.storage.sql import Base, SqlStorage
from tests.integration.conftest import ROOT
from tests.unit.test_storage_sql import make_run, result_for, settle

pytestmark = pytest.mark.integration


# --------------------------------------------------------------------------- PostgreSQL


@pytest.fixture
async def pg(postgres_url: str) -> AsyncIterator[SqlStorage]:
    storage = SqlStorage(postgres_url)
    yield storage
    await storage.close()


async def test_postgres_migrations_match_the_models(postgres_url: str) -> None:
    await upgrade_async(postgres_url)
    assert await current(postgres_url) == head()
    storage = SqlStorage(postgres_url, auto_migrate=False)

    def diff(conn: Connection) -> list[Any]:
        diffs: list[Any] = compare_metadata(MigrationContext.configure(conn), Base.metadata)
        return diffs

    async with storage.engine.connect() as conn:
        assert await conn.run_sync(diff) == []
    await storage.close()


async def test_postgres_upserts_and_history_queries(pg: SqlStorage) -> None:
    suite = {"name": "nightly", "tasks": [{"plugin": "shell", "name": "flaky"}]}
    runs = []
    for i, status in enumerate(["passed", "failed", "passed"]):
        run = make_run(suite, commit="c1", run_id=f"pgrun{i}")
        run.record.status.created_at = run.record.status.created_at.replace(hour=i)
        first = result_for(run, 0, status)  # type: ignore[arg-type]
        await settle(pg, run, first)
        await pg.write(run.record, [first, result_for(run, 0, "error", worker="late")])
        runs.append(run)

    history = await pg.task_history("nightly", "flaky")
    assert [h.status for h in history] == ["passed", "failed", "passed"]  # newest first
    assert {h.worker_id for h in history} == {"w1"}  # duplicates didn't overwrite
    [flaky] = await pg.flaky(suite="nightly")
    assert (flaky.flips, flaky.mixed_commits) == (2, ["c1"])
    view = await pg.run_view(runs[1].run_id)
    assert view is not None and view.status.state == "failed"


async def test_postgres_benchmarks(pg: SqlStorage) -> None:
    suite = {"name": "onnx", "tasks": [{"plugin": "onnx_benchmark", "params": {"model": "m.onnx"}}]}
    run = make_run(suite)
    await settle(
        pg,
        run,
        result_for(run, metrics={"bs1.p95_ms": 2.0, "bs4.p95_ms": 5.0}, labels={"provider": "CPU"}),
    )
    assert [(p.batch_size, p.p95_ms) for p in await pg.benchmark_trend("m")] in (
        [(1, 2.0), (4, 5.0)],
        [(4, 5.0), (1, 2.0)],
    )


# --------------------------------------------------------------------------- MongoDB


@pytest.fixture
async def mongo(mongo_server: str, mongo_db: str) -> AsyncIterator[MongoStorage]:
    storage = MongoStorage(mongo_server, mongo_db)
    yield storage
    await storage.close()


async def test_mongo_keeps_every_attempt_once(mongo: MongoStorage) -> None:
    run = make_run(
        {"name": "nightly", "tasks": [{"plugin": "shell", "name": "unit", "repeat": 2}]},
        commit="c9",
    )
    retried = result_for(run, 0, "timeout", final=False)
    passed = result_for(run, 0, "passed", attempt=1, metrics={"tests": 3}, labels={"os": "linux"})
    other = result_for(run, 1, "failed")
    await mongo.write(run.record, [retried, passed])
    await mongo.write(run.record, [passed, other, retried])  # replays are harmless

    attempts = await mongo.attempts(run.run_id)
    assert [(a.name, a.attempt, a.status, a.final) for a in attempts] == [
        ("unit[1]", 0, "timeout", False),
        ("unit[1]", 1, "passed", True),
        ("unit[2]", 0, "failed", True),
    ]
    assert attempts[1].labels == {"os": "linux"} and attempts[1].metrics == {"tests": 3}
    raw = await mongo.results.find_one({"_id": f"{passed.task_id}:1"})
    assert raw is not None and raw["suite"] == "nightly" and raw["commit"] == "c9"
    index_keys = [list(ix["key"]) async for ix in await mongo.results.list_indexes()]
    assert ["run_id", "status"] in index_keys
    assert await mongo.ping()


async def test_mongo_logs_are_chunked_and_found_by_id_or_name(mongo: MongoStorage) -> None:
    run = make_run()
    big = "x" * (LOG_CHUNK_CHARS + 10)
    first = result_for(run, 0, "error", final=False).model_copy(update={"stdout_tail": "boom"})
    second = result_for(run, 0, "passed", attempt=1).model_copy(update={"stdout_tail": big})
    await mongo.write(run.record, [first, second])

    task_id = run.record.specs[0].task_id
    assert await mongo.logs.count_documents({"task_id": task_id, "attempt": 1}) == 2
    assert await mongo.log(run.run_id, task_id) == big  # latest attempt by default
    assert await mongo.log(run.run_id, "unit", attempt=0) == "boom"  # by task name
    assert await mongo.log(run.run_id, task_id, attempt=7) is None
    assert await mongo.log("no-such-run", task_id) is None


# --------------------------------------------------------------------------- end to end


def orx(env: dict[str, str], *args: str, timeout: float = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "orchestrix", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def test_results_are_queryable_in_both_stores(
    worker_env: dict[str, str],
    postgres_url: str,
    mongo_server: str,
    mongo_db: str,
    controller_url: str,
    spawn_controller: Callable[[], subprocess.Popen[bytes]],
    spawn_worker: Callable[[str], subprocess.Popen[bytes]],
    tmp_path: Path,
) -> None:
    worker_env.update(ORX_SQL_URL=postgres_url, ORX_MONGO_URL=mongo_server, ORX_MONGO_DB=mongo_db)
    marker = tmp_path / "first-attempt-done"
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        yaml.safe_dump(
            {
                "name": "storage-e2e",
                "defaults": {"timeout_s": 30, "max_retries": 1},
                "tasks": [
                    {"plugin": "shell", "name": "hello", "params": {"command": ["echo", "hi"]}},
                    {
                        # Hangs (and times out) on its first attempt only, then passes.
                        "plugin": "shell",
                        "name": "slow-once",
                        "timeout_s": 1,
                        "params": {
                            "command": [
                                sys.executable,
                                "-c",
                                f"import pathlib, time; p = pathlib.Path(r'{marker}')\n"
                                "if not p.exists():\n    p.touch(); time.sleep(30)\n"
                                "print('second time lucky')",
                            ]
                        },
                    },
                ],
            }
        )
    )
    spawn_controller()
    spawn_worker("w1")
    health = httpx.get(f"{controller_url}/health", timeout=5).json()
    assert health["storage"] == {"sql": True, "mongo": True}

    run = orx(worker_env, "run", str(suite), "--commit", "deadbeef")
    assert run.returncode == 0, run.stdout + run.stderr
    run_id = run.stdout.split("Run ", 1)[1].split(":", 1)[0].strip()

    # SQL: the run, its tasks' history, and the retry flagged as flaky.
    out = orx(worker_env, "history", "runs").stdout
    assert run_id in out and "storage-e2e" in out and "deadbeef" in out
    out = orx(worker_env, "history", "task", "storage-e2e", "slow-once").stdout
    assert "passed" in out and run_id[:12] in out
    out = orx(worker_env, "history", "flaky", "--suite", "storage-e2e").stdout
    assert "slow-once" in out and "hello" not in out

    # Mongo: every attempt, including the one that timed out, and the captured output.
    out = orx(worker_env, "attempts", run_id).stdout
    assert "timeout" in out and "retried" in out and out.count("passed") == 2
    logs = orx(worker_env, "logs", run_id, "slow-once")
    assert logs.returncode == 0 and "second time lucky" in logs.stdout
