from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pytest

from orchestrix.models import TaskSpec
from orchestrix.worker.executor import SubprocessExecutor
from tests.support.plugins import EXTRA_PLUGINS

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def executor() -> SubprocessExecutor:
    env = {"ORX_EXTRA_PLUGINS": json.dumps(EXTRA_PLUGINS), "PYTHONPATH": str(ROOT)}
    return SubprocessExecutor(kill_grace_s=0.5, workdir=ROOT, env=env)


def spec(plugin: str, params: dict[str, object] | None = None, timeout_s: int = 30) -> TaskSpec:
    return TaskSpec(run_id="r1", plugin=plugin, params=params or {}, timeout_s=timeout_s)


async def test_runs_plugin_in_a_separate_process(executor: SubprocessExecutor) -> None:
    s = spec("test_pid")
    result = await executor.execute(s, worker_id="w1")
    assert result.status == "passed"
    assert result.task_id == s.task_id and result.worker_id == "w1"
    assert result.metrics["pid"] != os.getpid()


async def test_shell_task_through_child(executor: SubprocessExecutor) -> None:
    s = spec("shell", {"command": [sys.executable, "-c", "print('hi from child')"]})
    result = await executor.execute(s, worker_id="w1")
    assert result.status == "passed"
    assert "hi from child" in result.stdout_tail


async def test_python_level_hang_is_killed_at_timeout_plus_grace(
    executor: SubprocessExecutor,
) -> None:
    start = time.monotonic()
    result = await executor.execute(spec("test_hang", timeout_s=1), worker_id="w1")
    elapsed = time.monotonic() - start
    assert result.status == "timeout"
    assert "exceeding timeout of 1s" in (result.error or "")
    assert "about to hang" in result.stdout_tail  # partial output is kept
    assert 1.0 <= elapsed < 4.0


async def test_hanging_shell_command_with_grandchild_is_killed(
    executor: SubprocessExecutor,
) -> None:
    hang = (
        "import subprocess, sys; "
        "subprocess.run([sys.executable, '-c', 'import time; time.sleep(60)'])"
    )
    start = time.monotonic()
    result = await executor.execute(
        spec("shell", {"command": [sys.executable, "-c", hang]}, timeout_s=1), worker_id="w1"
    )
    assert result.status == "timeout"
    assert time.monotonic() - start < 4.0


async def test_hard_crash_becomes_error_with_output(executor: SubprocessExecutor) -> None:
    result = await executor.execute(spec("test_exit"), worker_id="w1")
    assert result.status == "error"
    assert "exited with code 3" in (result.error or "")
    assert "crashing now" in result.stdout_tail


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
async def test_killed_by_signal_is_reported(executor: SubprocessExecutor) -> None:
    result = await executor.execute(spec("test_signal"), worker_id="w1")
    assert result.status == "error"
    assert "killed by signal 9" in (result.error or "")


async def test_unknown_plugin_is_an_error_result(executor: SubprocessExecutor) -> None:
    result = await executor.execute(spec("nope"), worker_id="w1")
    assert result.status == "error"
    assert "unknown plugin 'nope'" in (result.error or "")


async def test_attempt_is_preserved(executor: SubprocessExecutor) -> None:
    s = spec("test_pid").model_copy(update={"attempt": 2})
    result = await executor.execute(s, worker_id="w1")
    assert result.attempt == 2
