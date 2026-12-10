"""Controller HTTP API, in-process (ASGI transport) with the in-memory queue and store."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from orchestrix.config import Settings
from orchestrix.controller.api import check_suite, create_app
from orchestrix.controller.store import InMemoryRunStore
from orchestrix.models import Suite
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue import InMemoryQueue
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
def app(queue: InMemoryQueue) -> FastAPI:
    return create_app(
        Settings(),
        queue=queue,
        store=InMemoryRunStore(),
        registry=PluginRegistry.from_entry_points(),
    )


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as c,
    ):
        yield c


async def eventually(predicate: Callable[[], Any], limit_s: float = 5.0) -> None:
    async with asyncio.timeout(limit_s):
        while not await predicate():  # noqa: ASYNC110 - polling is fine in tests
            await asyncio.sleep(0.02)


async def test_health(client: httpx.AsyncClient) -> None:
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "queue": True, "active_runs": 0}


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
