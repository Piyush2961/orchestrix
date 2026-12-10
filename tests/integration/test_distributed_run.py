"""Phase 3 acceptance: two real worker processes split a 20-task suite, and a hanging task is
killed at its timeout."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from orchestrix.cli import app

pytestmark = [pytest.mark.integration, pytest.mark.slow]

ROOT = Path(__file__).resolve().parents[2]
HANG = (
    "import subprocess, sys; "
    "subprocess.run([sys.executable, '-c', 'import time; time.sleep(3600)'])"
)


@pytest.fixture
def worker_env(redis_url: str, prefix: str) -> dict[str, str]:
    return {
        **os.environ,
        "ORX_REDIS_URL": redis_url,
        "ORX_REDIS_PREFIX": prefix,
        "ORX_BLOCK_MS": "500",
        "ORX_KILL_GRACE_S": "1",
    }


@pytest.fixture
def workers(worker_env: dict[str, str]) -> Iterator[list[subprocess.Popen[bytes]]]:
    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "orchestrix", "worker", "--id", wid],
            cwd=ROOT,
            env=worker_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        for wid in ("w1", "w2")
    ]
    yield procs
    for p in procs:
        if p.poll() is None:
            p.send_signal(signal.SIGINT if sys.platform == "win32" else signal.SIGTERM)
    for p in procs:
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def test_two_workers_split_suite_and_hanging_task_is_killed(
    tmp_path: Path, worker_env: dict[str, str], workers: list[subprocess.Popen[bytes]]
) -> None:
    suite = {
        "name": "phase3",
        "defaults": {"timeout_s": 30, "max_retries": 0},
        "tasks": [
            {
                "plugin": "shell",
                "params": {"command": [sys.executable, "-c", "import time; time.sleep(0.3)"]},
                "repeat": 19,
            },
            {
                "plugin": "shell",
                "timeout_s": 2,
                "params": {"command": [sys.executable, "-c", HANG]},
            },
        ],
    }
    path = tmp_path / "suite.yaml"
    path.write_text(yaml.safe_dump(suite))

    start = time.monotonic()
    result = CliRunner().invoke(app, ["run", str(path)], env=worker_env)
    elapsed = time.monotonic() - start

    out = result.output
    assert result.exit_code == 1, out  # the hanging task times out
    assert "19 passed" in out
    assert out.count("timeout") >= 2  # progress line + table row
    assert " on w1" in out and " on w2" in out, out  # both workers took tasks
    assert elapsed < 30, f"run took {elapsed:.1f}s"

    # Workers survive the timeout and shut down gracefully on SIGTERM.
    for p in workers:
        assert p.poll() is None
        p.send_signal(signal.SIGINT if sys.platform == "win32" else signal.SIGTERM)
    for p in workers:
        assert p.wait(timeout=15) == 0
        log = p.stdout.read().decode() if p.stdout else ""
        assert "stopped after" in log, log
