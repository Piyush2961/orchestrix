"""Cross-platform subprocess helper that kills the *whole process tree* on timeout.

``subprocess.run(..., timeout=...)`` only kills the direct child. With ``shell=True`` (or a
test runner that spawns workers) a grandchild can keep the output pipe open, so the parent
hangs in ``communicate()`` even after the "timeout". We start the child in its own process
group/session and kill the group instead.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CommandResult:
    returncode: int | None  # None when the command timed out
    output: str  # stdout and stderr interleaved
    timed_out: bool


def run_command(
    args: str | Sequence[str],
    *,
    shell: bool = False,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float | None = None,
) -> CommandResult:
    full_env = {**os.environ, **env} if env else None
    kwargs: dict[str, object] = {}
    if sys.platform == "win32":  # literal check so mypy knows the Windows-only constant
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True

    proc = subprocess.Popen(  # running user-specified commands is the point
        args,
        shell=shell,
        cwd=cwd,
        env=full_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        **kwargs,  # type: ignore[call-overload]
    )
    try:
        out, _ = proc.communicate(timeout=timeout)
        return CommandResult(proc.returncode, _decode(out), timed_out=False)
    except subprocess.TimeoutExpired:
        _kill_tree(proc)
        try:
            out, _ = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            out = b""
        return CommandResult(None, _decode(out), timed_out=True)
    except BaseException:
        _kill_tree(proc)
        proc.wait()
        raise


def _kill_tree(proc: subprocess.Popen[bytes]) -> None:
    # On POSIX we kill the group even if the direct child already exited: grandchildren in the
    # same session may still be alive and holding the output pipe.
    try:
        if sys.platform == "win32":
            if proc.poll() is None:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                    capture_output=True,
                    check=False,
                )
        else:
            os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    if proc.poll() is None:
        proc.kill()


def _decode(data: bytes | None) -> str:
    return (data or b"").decode("utf-8", errors="replace")
