"""Phase 5 acceptance: ``orx run`` returns a run id; ``orx status`` shows live progress.

Real processes all the way: a controller (uvicorn), workers, and the ``orx`` CLI, sharing
one Redis. Also: a controller killed mid-run resumes the run when it comes back.
"""

from __future__ import annotations

import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest
import yaml

from tests.integration.conftest import ROOT

pytestmark = [pytest.mark.integration, pytest.mark.slow]

Spawn = Callable[[str], subprocess.Popen[bytes]]
SLEEP = [sys.executable, "-c", "import sys, time; time.sleep(float(sys.argv[1]))"]


def orx(env: dict[str, str], *args: str, timeout: float = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "orchestrix", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def write_suite(path: Path, n: int, seconds: float, **extra: object) -> Path:
    suite = {
        "name": path.stem,
        "defaults": {"timeout_s": 30, "max_retries": 0},
        "tasks": [{"plugin": "shell", "params": {"command": [*SLEEP, str(seconds)]}, "repeat": n}],
        **extra,
    }
    path.write_text(yaml.safe_dump(suite))
    return path


def run_view(url: str, run_id: str) -> dict[str, object]:
    data: dict[str, object] = httpx.get(f"{url}/runs/{run_id}", timeout=5).json()
    return data


def done(url: str, run_id: str) -> int:
    status = run_view(url, run_id)["status"]
    assert isinstance(status, dict)
    return (
        int(status["passed"])
        + int(status["failed"])
        + int(status["errored"])
        + int(status["skipped"])
    )


def wait_until(predicate: Callable[[], bool], limit_s: float, what: str) -> None:
    deadline = time.monotonic() + limit_s
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.1)


@pytest.mark.usefixtures("controller")
def test_run_returns_id_and_status_shows_live_progress(
    tmp_path: Path, worker_env: dict[str, str], controller_url: str, spawn_worker: Spawn
) -> None:
    suite = write_suite(tmp_path / "progress.yaml", 8, 0.5)
    spawn_worker("w1"), spawn_worker("w2")

    submitted = orx(worker_env, "run", str(suite), "--detach")
    assert submitted.returncode == 0, submitted.stderr
    run_id = submitted.stdout.strip()
    assert len(run_id) == 32, submitted.stdout

    snapshot = orx(worker_env, "status", run_id)
    assert snapshot.returncode == 0, snapshot.stderr
    assert run_id in snapshot.stdout and "running" in snapshot.stdout
    assert "/8" in snapshot.stdout

    watched = orx(worker_env, "status", run_id, "--watch", "--interval", "0.2")
    assert watched.returncode == 0, watched.stdout + watched.stderr
    assert "completed" in watched.stdout and "8/8" in watched.stdout
    assert "8 passed" in watched.stdout

    view = run_view(controller_url, run_id)
    tasks = view["tasks"]
    assert isinstance(tasks, list)
    assert {t["worker_id"] for t in tasks} == {"w1", "w2"}

    report = orx(worker_env, "report", run_id)
    assert report.returncode == 0
    assert "8 tasks: 8 passed" in report.stdout

    listing = orx(worker_env, "status")
    assert run_id in listing.stdout and "completed" in listing.stdout

    workers = orx(worker_env, "workers")
    assert workers.stdout.split() == ["w1", "w2"]


@pytest.mark.usefixtures("controller")
def test_orx_run_follows_and_exits_nonzero_on_failure(
    tmp_path: Path, worker_env: dict[str, str], spawn_worker: Spawn
) -> None:
    path = tmp_path / "mixed.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "mixed",
                "defaults": {"max_retries": 0},
                "tasks": [
                    {"plugin": "shell", "params": {"command": [*SLEEP, "0"]}, "repeat": 2},
                    {"plugin": "shell", "params": {"command": [sys.executable, "-c", "1/0"]}},
                ],
            }
        )
    )
    spawn_worker("w1")
    junit, page = tmp_path / "reports" / "junit.xml", tmp_path / "reports" / "report.html"
    result = orx(worker_env, "run", str(path), "--junit", str(junit), "--html", str(page))
    assert result.returncode == 1, result.stdout + result.stderr
    assert "task(s) queued" in result.stdout
    assert "3 tasks: 2 passed, 1 failed" in result.stdout

    # Phase 7: the reports CI picks up.
    suite = ET.parse(junit).getroot()[0]
    assert (suite.get("tests"), suite.get("failures"), suite.get("errors")) == ("3", "1", "0")
    names = [c.get("name") for c in suite.iter("testcase")]
    assert names == ["shell-1[1]", "shell-1[2]", "shell-2"]
    failed = next(c for c in suite.iter("testcase") if c.find("failure") is not None)
    assert "ZeroDivisionError" in (failed.findtext("system-out") or "")
    assert "shell-2" in page.read_text(encoding="utf-8")


def test_killed_controller_resumes_the_run_on_restart(
    tmp_path: Path,
    worker_env: dict[str, str],
    controller_url: str,
    spawn_controller: Callable[[], subprocess.Popen[bytes]],
    spawn_worker: Spawn,
) -> None:
    first = spawn_controller()
    suite = write_suite(tmp_path / "resume.yaml", 6, 0.4)
    spawn_worker("w1")
    run_id = orx(worker_env, "run", str(suite), "-d").stdout.strip()
    wait_until(lambda: done(controller_url, run_id) >= 1, 20, "the first result")

    first.kill()  # no graceful shutdown: nothing gets flushed
    first.wait()
    time.sleep(1.5)  # the worker keeps finishing tasks with nobody listening
    spawn_controller()

    watched = orx(worker_env, "status", run_id, "--watch", "--interval", "0.2")
    assert watched.returncode == 0, watched.stdout + watched.stderr
    assert "completed" in watched.stdout and "6 passed" in watched.stdout


@pytest.mark.usefixtures("controller")
def test_cancelled_run_skips_queued_tasks(
    tmp_path: Path, worker_env: dict[str, str], spawn_worker: Spawn
) -> None:
    suite = write_suite(tmp_path / "cancel.yaml", 4, 0.1)
    run_id = orx(worker_env, "run", str(suite), "-d").stdout.strip()
    cancelled = orx(worker_env, "cancel", run_id)
    assert cancelled.returncode == 0, cancelled.stderr
    spawn_worker("w1")  # only now does anyone pick the tasks up

    watched = orx(worker_env, "status", run_id, "--watch", "--interval", "0.2")
    assert watched.returncode == 0, watched.stdout + watched.stderr
    assert "cancelled" in watched.stdout and "4 skipped" in watched.stdout


def test_unreachable_controller(worker_env: dict[str, str], tmp_path: Path) -> None:
    suite = write_suite(tmp_path / "nobody.yaml", 1, 0)
    result = orx(worker_env, "run", str(suite))  # no controller fixture: nothing listening
    assert result.returncode == 2
    assert "Cannot reach the controller" in result.stderr
