"""``shell`` plugin: run an arbitrary command; pass if it exits with the expected code."""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from orchestrix.plugins._proc import run_command
from orchestrix.plugins.base import BasePlugin, PluginOutcome, tail


class ShellParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    command: str | list[str] = Field(
        description="A string runs through the system shell; a list is executed directly."
    )
    cwd: str | None = None
    env: dict[str, str] = Field(default_factory=dict)
    expect_exit_code: int = 0


class ShellPlugin(BasePlugin[ShellParams]):
    name = "shell"
    ParamsModel = ShellParams

    def run(self, params: ShellParams) -> PluginOutcome:
        cwd = self.ctx.workdir / params.cwd if params.cwd else self.ctx.workdir
        res = run_command(
            params.command,
            shell=isinstance(params.command, str),
            cwd=Path(cwd),
            env=params.env,
            timeout=self.ctx.timeout_s,
        )
        output = tail(res.output)
        if res.timed_out:
            return PluginOutcome(
                status="timeout",
                stdout_tail=output,
                error=f"command exceeded {self.ctx.timeout_s}s",
            )
        assert res.returncode is not None
        metrics = {"exit_code": float(res.returncode)}
        if res.returncode == params.expect_exit_code:
            return PluginOutcome(status="passed", metrics=metrics, stdout_tail=output)
        return PluginOutcome(
            status="failed",
            metrics=metrics,
            stdout_tail=output,
            error=f"exit code {res.returncode}, expected {params.expect_exit_code}",
        )
