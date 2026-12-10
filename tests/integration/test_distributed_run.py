"""Phase 3 acceptance: two real worker processes split a 20-task suite, and a hanging task is
killed at its timeout."""

from __future__ import annotations

import signal
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from orchestrix.cli import app

# `orx run` and `orx workers` talk to a controller.
pytestmark = [pytest.mark.integration, pytest.mark.slow, pytest.mark.usefixtures("controller")]

HANG = (
    "import subprocess, sys; "
    "subprocess.run([sys.executable, '-c', 'import time; time.sleep(3600)'])"
)


@pytest.fixture
def workers(
    spawn_worker: Callable[[str], subprocess.Popen[bytes]],
) -> list[subprocess.Popen[bytes]]:
    return [spawn_worker("w1"), spawn_worker("w2")]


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
