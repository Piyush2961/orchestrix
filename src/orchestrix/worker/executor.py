"""Run each task in its own child process, so a crash, leak or hang can't take the worker down.

The child (``python -m orchestrix.worker.child``) leads a new process group/session. If it is
still running ``timeout_s + kill_grace_s`` after start, the whole tree is killed and the task
is reported as ``timeout``. Plugins that spawn commands (shell, pytest) enforce ``timeout_s``
themselves and report a precise timeout first; the grace period makes the executor a backstop
for plugins stuck in Python code.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import sys
import tempfile
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from pydantic import ValidationError

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.plugins._proc import kill_process_tree, new_group_kwargs
from orchestrix.plugins.base import TAIL_CHARS, tail

log = logging.getLogger(__name__)

CHILD_MODULE = "orchestrix.worker.child"
_KEEP_BYTES = TAIL_CHARS * 4  # utf-8 worst case


class Executor(Protocol):
    async def execute(self, spec: TaskSpec, *, worker_id: str) -> TaskResult: ...


class SubprocessExecutor:
    def __init__(
        self,
        *,
        kill_grace_s: float = 2.0,
        python: str | None = None,
        workdir: Path | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.kill_grace_s = kill_grace_s
        self.python = python or sys.executable
        self.workdir = workdir or Path.cwd()
        self.env = {**os.environ, **env} if env else None

    async def execute(self, spec: TaskSpec, *, worker_id: str) -> TaskResult:
        started = datetime.now(UTC)
        with tempfile.TemporaryDirectory(prefix="orx-task-") as tmp:
            result_file = Path(tmp) / "result.json"
            proc = await asyncio.create_subprocess_exec(
                self.python,
                "-m",
                CHILD_MODULE,
                "--worker-id",
                worker_id,
                "--result",
                str(result_file),
                "--workdir",
                str(self.workdir),
                cwd=self.workdir,
                env=self.env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                **new_group_kwargs(),  # type: ignore[arg-type]
            )
            output = bytearray()
            reader = asyncio.create_task(_drain(proc.stdout, output))
            assert proc.stdin is not None
            try:
                proc.stdin.write(spec.model_dump_json().encode())
                await proc.stdin.drain()
                proc.stdin.close()
                await asyncio.wait_for(proc.wait(), timeout=spec.timeout_s + self.kill_grace_s)
            except TimeoutError:
                kill_process_tree(proc.pid)
                await proc.wait()
                await _finish(reader)
                log.warning("task %s killed after %ss", spec.task_id, spec.timeout_s)
                return TaskResult.for_spec(
                    spec,
                    status="timeout",
                    worker_id=worker_id,
                    started_at=started,
                    error=f"killed after exceeding timeout of {spec.timeout_s}s",
                    stdout_tail=_tail(output),
                )
            except BaseException:  # cancelled (shutdown) or broken pipe: never leak the child
                kill_process_tree(proc.pid)
                with contextlib.suppress(BaseException):
                    await asyncio.shield(proc.wait())
                reader.cancel()
                raise
            # Grandchildren may outlive the child and hold the pipe open: kill the group too.
            kill_process_tree(proc.pid, alive=False)
            await _finish(reader)
            return self._read_result(spec, worker_id, started, proc.returncode, result_file, output)

    def _read_result(
        self,
        spec: TaskSpec,
        worker_id: str,
        started: datetime,
        returncode: int | None,
        result_file: Path,
        output: bytearray,
    ) -> TaskResult:
        if result_file.exists():
            try:
                return TaskResult.model_validate_json(result_file.read_bytes())
            except ValidationError as exc:
                error = f"child wrote an invalid result: {exc}"
        elif returncode is not None and returncode < 0:
            error = f"task process killed by signal {-returncode}"
        else:
            error = f"task process exited with code {returncode} without a result"
        return TaskResult.for_spec(
            spec,
            status="error",
            worker_id=worker_id,
            started_at=started,
            error=error,
            stdout_tail=_tail(output),
        )


async def _drain(stream: asyncio.StreamReader | None, sink: bytearray) -> None:
    if stream is None:
        return
    while chunk := await stream.read(65536):
        sink.extend(chunk)
        if len(sink) > 2 * _KEEP_BYTES:
            del sink[:-_KEEP_BYTES]


async def _finish(reader: asyncio.Task[None]) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(reader, timeout=5)


def _tail(output: bytearray) -> str:
    return tail(bytes(output).decode("utf-8", errors="replace"))
