from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import ClassVar

import pytest
import yaml
from pydantic import BaseModel
from typer.testing import CliRunner

from orchestrix.cli import app
from orchestrix.local_runner import LocalRunner
from orchestrix.models import Suite
from orchestrix.plugins.base import BasePlugin, PluginOutcome
from orchestrix.plugins.registry import PluginRegistry

PY = sys.executable


class FlakyParams(BaseModel):
    fail_times: int = 0
    status: str = "error"


class FlakyPlugin(BasePlugin[FlakyParams]):
    """Returns ``status`` for the first ``fail_times`` attempts, then passes."""

    name = "flaky"
    ParamsModel = FlakyParams
    seen: ClassVar[dict[str, int]] = {}

    def run(self, params: FlakyParams) -> PluginOutcome:
        n = self.seen.get(self.ctx.task_id, 0)
        self.seen[self.ctx.task_id] = n + 1
        if n < params.fail_times:
            return PluginOutcome.model_validate({"status": params.status})
        return PluginOutcome(status="passed")


@pytest.fixture
def registry() -> PluginRegistry:
    FlakyPlugin.seen = {}
    reg = PluginRegistry.from_entry_points()
    reg.register(FlakyPlugin)
    return reg


def suite(tasks: list[dict[str, object]], **defaults: object) -> Suite:
    return Suite.model_validate({"name": "t", "defaults": defaults, "tasks": tasks})


class TestLocalRunner:
    def test_retries_errors_until_success(self, registry: PluginRegistry, tmp_path: Path) -> None:
        s = suite([{"plugin": "flaky", "params": {"fail_times": 2}}], max_retries=2)
        report = LocalRunner(registry, workdir=tmp_path).run(s)
        (spec,) = report.specs
        assert report.results[spec.task_id].status == "passed"
        assert report.attempts[spec.task_id] == 3
        assert report.ok and report.status.state == "completed"

    def test_retries_exhausted(self, registry: PluginRegistry, tmp_path: Path) -> None:
        s = suite([{"plugin": "flaky", "params": {"fail_times": 5}}], max_retries=1)
        report = LocalRunner(registry, workdir=tmp_path).run(s)
        assert report.status.errored == 1
        assert list(report.attempts.values()) == [2]
        assert not report.ok and report.status.state == "failed"

    def test_genuine_failures_are_not_retried(
        self, registry: PluginRegistry, tmp_path: Path
    ) -> None:
        s = suite([{"plugin": "flaky", "params": {"fail_times": 1, "status": "failed"}}])
        report = LocalRunner(registry, workdir=tmp_path).run(s)
        assert report.status.failed == 1
        assert list(report.attempts.values()) == [1]

    def test_unknown_plugin_is_error_result(self, registry: PluginRegistry, tmp_path: Path) -> None:
        s = suite([{"plugin": "ghost"}], max_retries=0)
        report = LocalRunner(registry, workdir=tmp_path).run(s)
        assert report.status.errored == 1
        assert "unknown plugin" in (next(iter(report.results.values())).error or "")

    def test_validate_reports_bad_plugins_and_params(self, registry: PluginRegistry) -> None:
        s = suite([{"plugin": "ghost"}, {"plugin": "shell", "params": {}}, {"plugin": "flaky"}])
        errors = LocalRunner(registry).validate(s)
        assert len(errors) == 2
        assert errors[0].startswith("task #1") and errors[1].startswith("task #2")

    def test_parallel_jobs_and_order_preserved(
        self, registry: PluginRegistry, tmp_path: Path
    ) -> None:
        sleep: dict[str, object] = {
            "plugin": "shell",
            "params": {"command": [PY, "-c", "import time; time.sleep(0.5)"]},
        }
        s = suite([sleep] * 6)
        seen: list[str] = []
        t0 = time.monotonic()
        report = LocalRunner(
            registry, jobs=6, workdir=tmp_path, on_result=lambda spec, _: seen.append(spec.task_id)
        ).run(s)
        elapsed = time.monotonic() - t0
        assert report.status.passed == 6
        assert seen == [spec.task_id for spec in report.specs]
        assert elapsed < 2.5, f"6 x 0.5s tasks with 6 jobs took {elapsed:.1f}s"

    def test_jobs_must_be_positive(self, registry: PluginRegistry) -> None:
        with pytest.raises(ValueError):
            LocalRunner(registry, jobs=0)


# ------------------------------------------------------------------------------------- CLI

runner = CliRunner()


def _write_suite(tmp_path: Path, tasks: list[dict[str, object]]) -> Path:
    p = tmp_path / "suite.yaml"
    p.write_text(yaml.safe_dump({"name": "cli-suite", "tasks": tasks}))
    return p


class TestCliRun:
    def test_run_local_passes(self, tmp_path: Path) -> None:
        p = _write_suite(
            tmp_path, [{"plugin": "shell", "repeat": 3, "params": {"command": [PY, "-c", "1"]}}]
        )
        result = runner.invoke(app, ["run", str(p), "--local", "-j", "3"])
        assert result.exit_code == 0, result.output
        assert "3 passed" in result.output
        assert "cli-suite" in result.output

    def test_run_local_failure_exit_code_and_verbose(self, tmp_path: Path) -> None:
        code = "import sys; print('oh no'); sys.exit(1)"
        p = _write_suite(tmp_path, [{"plugin": "shell", "params": {"command": [PY, "-c", code]}}])
        result = runner.invoke(app, ["run", str(p), "--local", "-v"])
        assert result.exit_code == 1
        assert "1 failed" in result.output
        assert "oh no" in result.output

    def test_run_rejects_invalid_plugin_params_before_running(self, tmp_path: Path) -> None:
        p = _write_suite(tmp_path, [{"plugin": "shell", "params": {"cmd": "typo"}}])
        result = runner.invoke(app, ["run", str(p), "--local"])
        assert result.exit_code == 1
        assert "task #1" in result.output

    def test_distributed_run_without_redis_exits_2(self, tmp_path: Path) -> None:
        p = _write_suite(tmp_path, [{"plugin": "shell", "params": {"command": "true"}}])
        result = runner.invoke(app, ["run", str(p)], env={"ORX_REDIS_URL": "redis://127.0.0.1:1/0"})
        assert result.exit_code == 2
        assert "Cannot reach Redis" in result.output

    def test_plugins_command(self) -> None:
        result = runner.invoke(app, ["plugins"])
        assert result.exit_code == 0
        assert "shell" in result.output and "pytest" in result.output
