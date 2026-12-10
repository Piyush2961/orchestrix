"""Phase 4 acceptance: workers die, tasks don't.

* SIGKILL a worker while it runs a task: its lease lapses and the surviving worker reclaims
  and finishes it, so the run still passes in full.
* A task that times out is retried with backoff and passes on its second attempt.
"""

from __future__ import annotations

import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from tests.integration.conftest import ROOT, stop_process

# `orx run` and `orx workers` talk to a controller.
pytestmark = [pytest.mark.integration, pytest.mark.slow, pytest.mark.usefixtures("controller")]

Spawn = Callable[[str], subprocess.Popen[bytes]]

# Appends its pid to argv[1] (so the test can see which runs started), then sleeps.
RECORD_AND_SLEEP = (
    "import os, sys, time; "
    "open(sys.argv[1], 'a').write(f'{os.getpid()}\\n'); "
    "time.sleep(float(sys.argv[2]))"
)
# Hangs past its timeout the first time it runs (marker file absent), passes after that.
SLOW_FIRST_TIME = (
    "import os, sys, time; "
    "first = not os.path.exists(sys.argv[1]); "
    "open(sys.argv[1], 'a').close(); "
    "time.sleep(30 if first else 0)"
)


def write_suite(path: Path, tasks: list[dict[str, object]], **defaults: object) -> Path:
    path.write_text(yaml.safe_dump({"name": path.stem, "defaults": defaults, "tasks": tasks}))
    return path


def start_run(suite: Path, env: dict[str, str]) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-m", "orchestrix", "run", str(suite)],
        cwd=ROOT,
        env={**env, "COLUMNS": "200"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def wait_until(predicate: Callable[[], bool], limit_s: float, what: str) -> None:
    deadline = time.monotonic() + limit_s
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)


def lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").split() if path.exists() else []


def test_killed_worker_task_finishes_on_the_other_worker(
    tmp_path: Path, worker_env: dict[str, str], spawn_worker: Spawn
) -> None:
    started = tmp_path / "started.txt"
    command = [sys.executable, "-c", RECORD_AND_SLEEP, str(started), "1.5"]
    suite = write_suite(
        tmp_path / "chaos.yaml",
        [{"plugin": "shell", "params": {"command": command}, "repeat": 6}],
        timeout_s=30,
        max_retries=0,  # recovery must come from reclaiming, not from a retry
    )
    w1, w2 = spawn_worker("w1"), spawn_worker("w2")
    run = start_run(suite, worker_env)
    try:
        # Both workers (concurrency 1) are mid-task once two runs have started.
        wait_until(lambda: len(lines(started)) >= 2, 20, "both workers to start a task")
        w1.kill()  # SIGKILL: no cleanup, no ack, no goodbye
        w1.wait()
        t_kill = time.monotonic()

        out, _ = run.communicate(timeout=60)
        recovered_in = time.monotonic() - t_kill
    finally:
        if run.poll() is None:
            run.kill()

    assert run.returncode == 0, out
    assert "6 passed" in out, out
    assert out.count(" on w2") == 6, out  # w1 never reported anything
    assert len(lines(started)) == 7  # the 6 tasks, plus one rerun of w1's task
    assert recovered_in < 30, f"took {recovered_in:.1f}s after the kill"

    assert stop_process(w2) == 0
    log = w2.stdout.read().decode() if w2.stdout else ""
    assert "reclaimed task" in log, log


def test_timed_out_task_is_retried_with_backoff(
    tmp_path: Path, worker_env: dict[str, str], spawn_worker: Spawn
) -> None:
    marker = tmp_path / "ran-once"
    suite = write_suite(
        tmp_path / "retry.yaml",
        [
            {
                "plugin": "shell",
                "timeout_s": 1,
                "params": {"command": [sys.executable, "-c", SLOW_FIRST_TIME, str(marker)]},
            }
        ],
        max_retries=2,
    )
    spawn_worker("w1")
    run = start_run(suite, worker_env)
    try:
        out, _ = run.communicate(timeout=60)
    finally:
        if run.poll() is None:
            run.kill()

    assert run.returncode == 0, out
    assert "retry" in out and "timeout" in out, out  # attempt 1 reported as retried
    assert "1 passed" in out, out
    assert "│ 2 " in out or "| 2 " in out, out  # attempts column


def test_orx_workers_lists_live_heartbeats(worker_env: dict[str, str], spawn_worker: Spawn) -> None:
    def live() -> str:
        return subprocess.run(
            [sys.executable, "-m", "orchestrix", "workers"],
            cwd=ROOT,
            env=worker_env,
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    w1, _w2 = spawn_worker("w1"), spawn_worker("w2")
    wait_until(lambda: live().split() == ["w1", "w2"], 20, "both heartbeats")
    w1.kill()  # its heartbeat expires (TTL 1s) instead of being cleared
    wait_until(lambda: live().split() == ["w2"], 10, "w1's heartbeat to expire")
