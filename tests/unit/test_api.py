"""Controller HTTP API, in-process (ASGI transport) with the in-memory queue and store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from orchestrix.config import Settings
from orchestrix.controller.api import _github_reporter, check_suite, create_app
from orchestrix.controller.store import InMemoryRunStore
from orchestrix.events import EventBus, RunCompleted, RunStarted
from orchestrix.models import Suite
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue import InMemoryQueue
from orchestrix.storage import SqlStorage, Storage
from orchestrix.worker.agent import WorkerAgent
from tests.unit.test_worker_agent import FakeExecutor

SUITE: dict[str, Any] = {
    "name": "api",
    "tasks": [{"plugin": "shell", "params": {"command": ["echo", "hi"]}, "repeat": 3}],
}


@pytest.fixture
def queue() -> InMemoryQueue:
    return InMemoryQueue()


@pytest.fixture
def app(queue: InMemoryQueue, tmp_path: Path) -> FastAPI:
    return create_app(
        Settings(),
        queue=queue,
        store=InMemoryRunStore(),
        registry=PluginRegistry.from_entry_points(),
        storage=Storage(sql=SqlStorage(f"sqlite:///{tmp_path / 'orx.db'}")),
    )


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c,
    ):
        yield c
        await app.state.storage.close()  # injected storage is the caller's to close


async def eventually(predicate: Callable[[], Any], limit_s: float = 5.0) -> None:
    async with asyncio.timeout(limit_s):
        while not await predicate():  # noqa: ASYNC110 - polling is fine in tests
            await asyncio.sleep(0.02)


async def test_health(client: httpx.AsyncClient) -> None:
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {
        "status": "ok",
        "queue": True,
        "active_runs": 0,
        "storage": {"sql": True},
    }


async def test_submit_returns_run_id_and_run_progresses(
    client: httpx.AsyncClient, queue: InMemoryQueue
) -> None:
    r = await client.post("/runs", json={"suite": SUITE})
    assert r.status_code == 201, r.text
    body = r.json()
    run_id = body["run_id"]
    assert body["total"] == 3 and body["warnings"] == []

    r = await client.get(f"/runs/{run_id}")
    assert r.status_code == 200
    view = r.json()
    assert view["status"]["state"] == "running"
    assert [t["state"] for t in view["tasks"]] == ["queued"] * 3
    assert "cursor" not in view and "specs" not in view  # internal fields stay internal

    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    task = asyncio.create_task(agent.run())

    async def finished() -> bool:
        state = (await client.get(f"/runs/{run_id}")).json()["status"]["state"]
        return bool(state == "completed")

    try:
        await eventually(finished)
        r = await client.get("/workers")
        assert r.json() == {"workers": ["w1"]}
    finally:
        agent.stop()
        await task

    runs = (await client.get("/runs")).json()
    assert [(x["run_id"], x["state"], x["done"], x["total"]) for x in runs] == [
        (run_id, "completed", 3, 3)
    ]


async def test_invalid_suite_shape_is_422(client: httpx.AsyncClient) -> None:
    r = await client.post("/runs", json={"suite": {"name": "x", "tasks": []}})
    assert r.status_code == 422


async def test_bad_plugin_params_are_422(client: httpx.AsyncClient) -> None:
    bad = {"name": "x", "tasks": [{"plugin": "shell", "params": {"nope": 1}}]}
    r = await client.post("/runs", json={"suite": bad})
    assert r.status_code == 422
    assert "task #1" in r.json()["detail"][0]


async def test_unknown_plugin_is_accepted_with_a_warning(client: httpx.AsyncClient) -> None:
    suite = {"name": "x", "tasks": [{"plugin": "onnx_bench", "tags": ["windows"]}]}
    r = await client.post("/runs", json={"suite": suite})
    assert r.status_code == 201
    assert "onnx_bench" in r.json()["warnings"][0]


async def test_unknown_run_is_404(client: httpx.AsyncClient) -> None:
    assert (await client.get("/runs/nope")).status_code == 404
    assert (await client.post("/runs/nope/cancel")).status_code == 404


async def test_cancel_then_cancel_again_is_409(client: httpx.AsyncClient) -> None:
    run_id = (await client.post("/runs", json={"suite": SUITE})).json()["run_id"]
    r = await client.post(f"/runs/{run_id}/cancel")
    assert r.status_code == 200
    assert r.json()["status"]["state"] == "cancelled"
    r = await client.post(f"/runs/{run_id}/cancel")
    assert r.status_code == 409


async def test_queue_outage_is_503_and_degraded_health(
    client: httpx.AsyncClient, queue: InMemoryQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def down(*_a: Any, **_k: Any) -> Any:
        raise ConnectionError("redis down")

    monkeypatch.setattr(queue, "enqueue", down)
    monkeypatch.setattr(queue, "live_workers", down)
    r = await client.post("/runs", json={"suite": SUITE})
    assert r.status_code == 503
    assert (await client.get("/health")).json()["status"] == "degraded"


def test_check_suite_separates_errors_from_warnings() -> None:
    suite = Suite.model_validate(
        {
            "name": "x",
            "tasks": [
                {"plugin": "shell", "params": {"command": "true"}},
                {"plugin": "shell", "params": {}},
                {"plugin": "mystery"},
            ],
        }
    )
    errors, warnings = check_suite(suite, PluginRegistry.from_entry_points())
    assert len(errors) == 1 and errors[0].startswith("task #2")
    assert len(warnings) == 1 and "task #3" in warnings[0]


# --------------------------------------------------------------------------- storage


async def run_to_completion(client: httpx.AsyncClient, queue: InMemoryQueue) -> str:
    run_id: str = (await client.post("/runs", json={"suite": SUITE, "commit": "abc"})).json()[
        "run_id"
    ]
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    task = asyncio.create_task(agent.run())

    async def stored() -> bool:
        runs = (await client.get("/history/runs")).json()
        return bool(runs and runs[0]["state"] == "completed")

    try:
        await eventually(stored)
    finally:
        agent.stop()
        await task
    return run_id


async def test_history_endpoints_read_sql(client: httpx.AsyncClient, queue: InMemoryQueue) -> None:
    run_id = await run_to_completion(client, queue)

    [run] = (await client.get("/history/runs", params={"suite": "api"})).json()
    assert (run["run_id"], run["passed"], run["commit"]) == (run_id, 3, "abc")
    assert (await client.get("/history/runs", params={"suite": "other"})).json() == []

    tasks = (
        await client.get("/history/tasks", params={"suite": "api", "name": "shell-1[2]"})
    ).json()
    assert [(t["run_id"], t["status"]) for t in tasks] == [(run_id, "passed")]
    assert (await client.get("/history/flaky")).json() == []
    r = await client.get("/history/benchmarks", params={"model": "squeezenet"})
    assert r.status_code == 200 and r.json() == []
    assert (await client.get("/history/tasks")).status_code == 422  # suite and name required


async def test_finished_run_falls_back_to_sql_once_gone_from_the_store(
    app: FastAPI, client: httpx.AsyncClient, queue: InMemoryQueue
) -> None:
    run_id = await run_to_completion(client, queue)
    await eventually(lambda: _idle(app))
    app.state.tracker.store.records.clear()  # the Redis record expired
    r = await client.get(f"/runs/{run_id}")
    assert r.status_code == 200
    body = r.json()
    assert body["status"]["state"] == "completed" and len(body["tasks"]) == 3
    assert body["commit"] == "abc"


async def _idle(app: FastAPI) -> bool:
    return bool(app.state.tracker.active_runs == 0)


async def test_mongo_endpoints_are_503_when_mongo_is_not_configured(
    client: httpx.AsyncClient,
) -> None:
    r = await client.get("/runs/x/attempts")
    assert r.status_code == 503 and "ORX_MONGO_URL" in r.json()["detail"]
    assert (await client.get("/runs/x/tasks/t/log")).status_code == 503


async def test_history_is_503_without_sql(queue: InMemoryQueue) -> None:
    app = create_app(
        Settings(),
        queue=queue,
        store=InMemoryRunStore(),
        registry=PluginRegistry.from_entry_points(),
        storage=Storage(),
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c,
    ):
        r = await c.get("/history/runs")
        assert r.status_code == 503 and "ORX_SQL_URL" in r.json()["detail"]
        assert (await c.get("/health")).json()["storage"] == {}


async def test_database_outage_is_503_and_degraded_health(
    app: FastAPI, client: httpx.AsyncClient
) -> None:
    sql = app.state.storage.sql
    app.state.storage.sql = SqlStorage("postgresql://u:p@127.0.0.1:1/none", auto_migrate=False)
    try:
        r = await client.get("/history/runs")
        assert r.status_code == 503 and "storage unavailable" in r.json()["detail"]
        health = (await client.get("/health")).json()
        assert health["status"] == "degraded" and health["storage"] == {"sql": False}
    finally:
        await app.state.storage.sql.close()
        app.state.storage.sql = sql


async def test_run_reports_are_served(client: httpx.AsyncClient, queue: InMemoryQueue) -> None:
    run_id = (await client.post("/runs", json={"suite": SUITE, "commit": "f00d"})).json()["run_id"]
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    task = asyncio.create_task(agent.run())

    async def finished() -> bool:
        return bool((await client.get(f"/runs/{run_id}")).json()["status"]["state"] == "completed")

    try:
        await eventually(finished)
    finally:
        agent.stop()
        await task

    page = await client.get(f"/runs/{run_id}/report.html")
    assert page.status_code == 200 and page.headers["content-type"].startswith("text/html")
    assert "api" in page.text and "f00d" in page.text

    xml = await client.get(f"/runs/{run_id}/junit.xml")
    assert xml.headers["content-type"].startswith("application/xml")
    assert 'tests="3" failures="0" errors="0" skipped="0"' in xml.text

    md = await client.get(f"/runs/{run_id}/summary.md")
    assert md.text.startswith("### ✅ Orchestrix: api")

    for suffix in ("report.html", "junit.xml", "summary.md"):
        assert (await client.get(f"/runs/nope/{suffix}")).status_code == 404


async def test_controller_publishes_run_events(queue: InMemoryQueue, tmp_path: Path) -> None:
    bus = EventBus()
    seen: list[str] = []
    bus.subscribe(RunStarted, lambda e: seen.append(f"started {e.total}"))
    bus.subscribe(RunCompleted, lambda e: seen.append(f"completed {e.run.status.state}"))
    storage = Storage(sql=SqlStorage(f"sqlite:///{tmp_path / 'orx.db'}"))
    app = create_app(
        Settings(),
        queue=queue,
        store=InMemoryRunStore(),
        registry=PluginRegistry.from_entry_points(),
        storage=storage,
        events=bus,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c,
    ):
        await c.post("/runs", json={"suite": SUITE})
        agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
        task = asyncio.create_task(agent.run())

        async def completed() -> bool:
            return len(seen) == 2

        try:
            await eventually(completed)
        finally:
            agent.stop()
            await task
    await storage.close()
    assert seen == ["started 3", "completed completed"]


def test_controller_github_reporter_needs_token_and_repo() -> None:
    assert _github_reporter(Settings(github_token=None, github_repo="o/r")) is None
    assert _github_reporter(Settings(github_token="t", github_repo="not valid")) is None
    gh = _github_reporter(
        Settings(github_token="t", github_repo="o/r", public_url="http://ctl:8000/")
    )
    assert gh is not None
    assert gh.target_url == "http://ctl:8000/runs/{run_id}/report.html"
    gh.close()
