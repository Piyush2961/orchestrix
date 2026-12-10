"""``orx run/status/report/cancel/workers`` against an in-process controller."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from orchestrix import cli
from orchestrix.client import ControllerClient
from orchestrix.config import Settings
from orchestrix.controller.api import create_app
from orchestrix.controller.store import InMemoryRunStore
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue import InMemoryQueue
from orchestrix.storage import SqlStorage, Storage
from orchestrix.worker.agent import WorkerAgent
from tests.unit.test_worker_agent import FakeExecutor

runner = CliRunner()


class InProcessClient(ControllerClient):
    """A ControllerClient whose HTTP goes to a TestClient instead of the network."""

    def __init__(self, http: TestClient) -> None:
        self.base_url = "http://testserver"
        self._http = http

    def close(self) -> None:  # the TestClient outlives each command
        pass


@pytest.fixture(autouse=True)
def wide_console(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli.console, "width", 160)


@pytest.fixture
def queue() -> InMemoryQueue:
    return InMemoryQueue()


@pytest.fixture
def http(
    queue: InMemoryQueue, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[TestClient]:
    app = create_app(
        Settings(),
        queue=queue,
        store=InMemoryRunStore(),
        registry=PluginRegistry.from_entry_points(),
        storage=Storage(sql=SqlStorage(f"sqlite:///{tmp_path / 'orx.db'}")),
    )
    with TestClient(app) as tc:
        monkeypatch.setattr(cli, "ControllerClient", lambda _url: InProcessClient(tc))
        yield tc


@pytest.fixture
def suite_file(tmp_path: Path) -> Path:
    path = tmp_path / "suite.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "cli-demo",
                "tasks": [{"plugin": "shell", "params": {"command": ["true"]}, "repeat": 3}],
            }
        )
    )
    return path


def start_worker(http: TestClient, queue: InMemoryQueue) -> WorkerAgent:
    """Run a worker on the TestClient's event loop (where the queue lives)."""
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    assert http.portal is not None
    http.portal.start_task_soon(agent.run)
    return agent


def test_run_detach_prints_only_the_run_id(http: TestClient, suite_file: Path) -> None:
    result = runner.invoke(cli.app, ["run", str(suite_file), "--detach"])
    assert result.exit_code == 0, result.output
    run_id = result.stdout.strip()
    assert len(run_id) == 32 and run_id.isalnum()
    assert http.get(f"/runs/{run_id}").json()["status"]["total"] == 3


def test_status_shows_progress_and_lists_runs(
    http: TestClient, queue: InMemoryQueue, suite_file: Path
) -> None:
    run_id = runner.invoke(cli.app, ["run", str(suite_file), "-d"]).stdout.strip()

    result = runner.invoke(cli.app, ["status", run_id])
    assert result.exit_code == 0, result.output
    assert "cli-demo" in result.output and "running" in result.output
    assert "0/3" in result.output and "3 queued" in result.output

    agent = start_worker(http, queue)
    try:
        result = runner.invoke(cli.app, ["status", run_id, "--watch", "--interval", "0.1"])
    finally:
        agent.stop()
    assert result.exit_code == 0, result.output
    assert "completed" in result.output and "3/3" in result.output
    assert "3 passed" in result.output

    listing = runner.invoke(cli.app, ["status"])
    assert run_id in listing.output and "completed" in listing.output


def test_run_follows_until_done_and_reports(
    http: TestClient, queue: InMemoryQueue, suite_file: Path
) -> None:
    agent = start_worker(http, queue)
    try:
        result = runner.invoke(cli.app, ["run", str(suite_file)])
    finally:
        agent.stop()
    assert result.exit_code == 0, result.output
    assert "3 task(s) queued" in result.output
    assert result.output.count("passed") >= 3
    assert "3 tasks: 3 passed" in result.output

    run_id = http.get("/runs").json()[0]["run_id"]
    report = runner.invoke(cli.app, ["report", run_id])
    assert report.exit_code == 0
    assert "3 tasks: 3 passed" in report.output


def test_cancel(http: TestClient, suite_file: Path) -> None:
    run_id = runner.invoke(cli.app, ["run", str(suite_file), "-d"]).stdout.strip()
    result = runner.invoke(cli.app, ["cancel", run_id])
    assert result.exit_code == 0
    assert "3 task(s) will be skipped" in result.output
    again = runner.invoke(cli.app, ["cancel", run_id])
    assert again.exit_code == 1
    assert "409" in again.output


def test_unknown_run_exits_1(http: TestClient) -> None:
    result = runner.invoke(cli.app, ["status", "nope"])
    assert result.exit_code == 1
    assert "no run nope" in result.output


def test_workers_via_controller(http: TestClient, queue: InMemoryQueue) -> None:
    assert "No live workers" in runner.invoke(cli.app, ["workers"]).output
    agent = start_worker(http, queue)
    try:
        assert http.portal is not None
        http.portal.call(queue.heartbeat, "w1", 30.0)
        assert runner.invoke(cli.app, ["workers"]).output.strip() == "w1"
    finally:
        agent.stop()


def test_unreachable_controller_exits_2(suite_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORX_CONTROLLER_URL", "http://127.0.0.1:9")  # discard port: refused
    for args in (["run", str(suite_file)], ["status", "x"], ["workers"]):
        result = runner.invoke(cli.app, args)
        assert result.exit_code == 2, (args, result.output)
        assert "Cannot reach the controller" in result.output


def test_history_commands_query_sql(
    http: TestClient, queue: InMemoryQueue, suite_file: Path
) -> None:
    agent = start_worker(http, queue)
    try:
        result = runner.invoke(cli.app, ["run", str(suite_file), "--commit", "cafe1234"])
    finally:
        agent.stop()
    assert result.exit_code == 0, result.output
    run_id = http.get("/runs").json()[0]["run_id"]

    def stored() -> bool:
        runs = http.get("/history/runs").json()
        return bool(runs and runs[0]["state"] == "completed")

    deadline = time.monotonic() + 5
    while not stored() and time.monotonic() < deadline:
        time.sleep(0.02)

    runs = runner.invoke(cli.app, ["history", "runs"])
    assert run_id in runs.output and "cafe1234" in runs.output and "3/3" in runs.output
    task = runner.invoke(cli.app, ["history", "task", "cli-demo", "shell-1[1]"])
    assert "passed" in task.output and run_id[:12] in task.output
    flaky = runner.invoke(cli.app, ["history", "flaky"])
    assert "No flaky tasks" in flaky.output
    bench = runner.invoke(cli.app, ["history", "bench", "squeezenet"])
    assert "No benchmarks" in bench.output


def test_mongo_commands_explain_when_mongo_is_off(http: TestClient) -> None:
    result = runner.invoke(cli.app, ["attempts", "some-run"])
    assert result.exit_code == 1
    assert "ORX_MONGO_URL" in result.output


def test_commit_is_detected_from_ci_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_SHA", "f00d")
    assert cli._detect_commit() == "f00d"
    monkeypatch.delenv("GITHUB_SHA")
    monkeypatch.setenv("GIT_COMMIT", "beef")
    assert cli._detect_commit() == "beef"
