from __future__ import annotations

import sys
import textwrap
import time
from pathlib import Path
from typing import ClassVar

import pytest
from pydantic import BaseModel

from orchestrix.plugins.base import BasePlugin, PluginContext, PluginOutcome, tail
from orchestrix.plugins.pytest_plugin import PytestPlugin, parse_junit
from orchestrix.plugins.registry import PluginRegistry, UnknownPluginError
from orchestrix.plugins.shell import ShellPlugin

PY = sys.executable


def ctx(tmp_path: Path, timeout_s: float = 30) -> PluginContext:
    return PluginContext(
        run_id="r", task_id="t", worker_id="w", timeout_s=timeout_s, workdir=tmp_path
    )


# ------------------------------------------------------------------ base / template method


class EchoParams(BaseModel):
    value: int


class RecordingPlugin(BasePlugin[EchoParams]):
    name = "recording"
    ParamsModel = EchoParams
    calls: ClassVar[list[str]] = []
    fail_in: ClassVar[str | None] = None

    def setup(self) -> None:
        self.calls.append("setup")
        if self.fail_in == "setup":
            raise RuntimeError("setup boom")

    def run(self, params: EchoParams) -> PluginOutcome:
        self.calls.append("run")
        if self.fail_in == "run":
            raise RuntimeError("run boom")
        return PluginOutcome(status="passed", metrics={"value": params.value})

    def teardown(self) -> None:
        self.calls.append("teardown")


@pytest.fixture(autouse=True)
def _reset_recording() -> None:
    RecordingPlugin.calls = []
    RecordingPlugin.fail_in = None


class TestTemplateMethod:
    def test_happy_path_order_and_result(self, tmp_path: Path) -> None:
        res = RecordingPlugin(ctx(tmp_path)).execute({"value": 7})
        assert RecordingPlugin.calls == ["setup", "run", "teardown"]
        assert res.status == "passed"
        assert res.metrics == {"value": 7}
        assert (res.task_id, res.run_id, res.worker_id) == ("t", "r", "w")
        assert res.finished_at >= res.started_at

    @pytest.mark.parametrize("stage", ["setup", "run"])
    def test_exception_becomes_error_and_teardown_still_runs(
        self, tmp_path: Path, stage: str
    ) -> None:
        RecordingPlugin.fail_in = stage
        res = RecordingPlugin(ctx(tmp_path)).execute({"value": 1})
        assert res.status == "error"
        assert res.error == f"RuntimeError: {stage} boom"
        assert "Traceback" in res.stdout_tail
        assert RecordingPlugin.calls[-1] == "teardown"

    def test_invalid_params_is_error_without_running(self, tmp_path: Path) -> None:
        res = RecordingPlugin(ctx(tmp_path)).execute({"value": "not-int"})
        assert res.status == "error"
        assert res.error is not None and res.error.startswith("invalid params")
        assert RecordingPlugin.calls == []


def test_tail_truncates_from_the_front() -> None:
    assert tail("abc", 10) == "abc"
    out = tail("x" * 50 + "END", 10)
    assert out.endswith("x" * 7 + "END") and "truncated" in out


# ---------------------------------------------------------------------------------- registry


class TestRegistry:
    def test_builtins_discovered_via_entry_points(self) -> None:
        reg = PluginRegistry.from_entry_points()
        assert {"shell", "pytest"} <= set(reg.names())
        assert reg.get("shell") is ShellPlugin
        assert not reg.load_errors

    def test_create_and_unknown(self, tmp_path: Path) -> None:
        reg = PluginRegistry()
        reg.register(RecordingPlugin)
        assert isinstance(reg.create("recording", ctx(tmp_path)), RecordingPlugin)
        with pytest.raises(UnknownPluginError, match="available: recording"):
            reg.create("nope", ctx(tmp_path))

    def test_rejects_non_plugins_and_name_clash(self) -> None:
        reg = PluginRegistry()
        with pytest.raises(TypeError):
            reg.register(object)
        reg.register(RecordingPlugin)
        reg.register(RecordingPlugin)  # idempotent for the same class
        with pytest.raises(ValueError, match="already registered"):
            reg.register(ShellPlugin, name="recording")

    def test_validate_params(self) -> None:
        reg = PluginRegistry()
        reg.register(RecordingPlugin)
        assert reg.validate_params("recording", {"value": 1}) is None
        assert "value" in (reg.validate_params("recording", {}) or "")
        assert "unknown plugin" in (reg.validate_params("ghost", {}) or "")


# ------------------------------------------------------------------------------------- shell


class TestShellPlugin:
    def test_string_command_passes(self, tmp_path: Path) -> None:
        res = ShellPlugin(ctx(tmp_path)).execute({"command": f'"{PY}" -c "print(42)"'})
        assert res.status == "passed", res.stdout_tail
        assert "42" in res.stdout_tail
        assert res.metrics["exit_code"] == 0

    def test_list_command_env_and_cwd(self, tmp_path: Path) -> None:
        (tmp_path / "sub").mkdir()
        code = "import os; print(os.environ['ORX_X'], os.path.basename(os.getcwd()))"
        res = ShellPlugin(ctx(tmp_path)).execute(
            {"command": [PY, "-c", code], "env": {"ORX_X": "hi"}, "cwd": "sub"}
        )
        assert res.status == "passed", res.stdout_tail
        assert "hi sub" in res.stdout_tail

    def test_nonzero_exit_fails_and_captures_stderr(self, tmp_path: Path) -> None:
        code = "import sys; sys.stderr.write('bad things'); sys.exit(3)"
        res = ShellPlugin(ctx(tmp_path)).execute({"command": [PY, "-c", code]})
        assert res.status == "failed"
        assert res.error == "exit code 3, expected 0"
        assert "bad things" in res.stdout_tail

    def test_expected_exit_code(self, tmp_path: Path) -> None:
        res = ShellPlugin(ctx(tmp_path)).execute(
            {"command": [PY, "-c", "raise SystemExit(3)"], "expect_exit_code": 3}
        )
        assert res.status == "passed"

    def test_timeout_kills_grandchildren(self, tmp_path: Path) -> None:
        # A shell that spawns a long-sleeping grandchild holding stdout open: naive
        # subprocess.run(timeout=...) would hang here until the grandchild exits.
        cmd = f'"{PY}" -c "import time; time.sleep(30)"'
        t0 = time.monotonic()
        res = ShellPlugin(ctx(tmp_path, timeout_s=1)).execute({"command": cmd})
        elapsed = time.monotonic() - t0
        assert res.status == "timeout"
        assert elapsed < 10, f"timeout took {elapsed:.1f}s; process tree not killed"

    def test_missing_executable_is_error(self, tmp_path: Path) -> None:
        res = ShellPlugin(ctx(tmp_path)).execute({"command": ["definitely-not-a-binary-xyz"]})
        assert res.status == "error"
        assert "FileNotFoundError" in (res.error or "")


# ------------------------------------------------------------------------------------ pytest


def _write_tests(root: Path) -> None:
    (root / "test_sample.py").write_text(
        textwrap.dedent(
            """
            import pytest

            def test_ok():
                assert True

            def test_bad():
                assert 1 == 2

            @pytest.mark.skip
            def test_skipped():
                pass

            @pytest.mark.slow
            def test_slow():
                assert True
            """
        )
    )
    (root / "pytest.ini").write_text("[pytest]\nmarkers =\n    slow: slow\n")


class TestPytestPlugin:
    def test_failures_parsed(self, tmp_path: Path) -> None:
        _write_tests(tmp_path)
        res = PytestPlugin(ctx(tmp_path, timeout_s=60)).execute({"path": "test_sample.py"})
        assert res.status == "failed", res.stdout_tail
        m = res.metrics
        assert (m["tests"], m["passed"], m["failures"], m["skipped"]) == (4, 2, 1, 1)
        assert res.error == "1 test(s) failed"

    def test_markers_and_keyword_select(self, tmp_path: Path) -> None:
        _write_tests(tmp_path)
        res = PytestPlugin(ctx(tmp_path, timeout_s=60)).execute(
            {"path": "test_sample.py", "markers": "not slow", "keyword": "ok"}
        )
        assert res.status == "passed", res.stdout_tail
        assert res.metrics["tests"] == 1

    def test_no_tests_is_skipped(self, tmp_path: Path) -> None:
        _write_tests(tmp_path)
        res = PytestPlugin(ctx(tmp_path, timeout_s=60)).execute(
            {"path": "test_sample.py", "keyword": "nothing_matches_this"}
        )
        assert res.status == "skipped"

    def test_missing_path_is_error(self, tmp_path: Path) -> None:
        res = PytestPlugin(ctx(tmp_path, timeout_s=60)).execute({"path": "does_not_exist.py"})
        assert res.status == "error"


def test_parse_junit_handles_testsuites_root(tmp_path: Path) -> None:
    p = tmp_path / "j.xml"
    p.write_text(
        '<testsuites><testsuite tests="3" failures="1" errors="0" skipped="1" time="0.5"/>'
        '<testsuite tests="2" failures="0" errors="1" skipped="0" time="0.25"/></testsuites>'
    )
    m = parse_junit(p)
    assert (m["tests"], m["failures"], m["errors"], m["skipped"], m["passed"]) == (5, 1, 1, 1, 2)
    assert m["duration_s"] == pytest.approx(0.75)


class TestRegistryExtraPaths:
    def test_loads_module_class_paths(self) -> None:
        from tests.support.plugins import EXTRA_PLUGINS

        reg = PluginRegistry.from_entry_points(extra=EXTRA_PLUGINS)
        assert {"test_hang", "test_pid", "shell"} <= set(reg.names())
        assert reg.load_errors == {}

    @pytest.mark.parametrize("path", ["no_colon", "nonexistent.module:X", "os:path", "os:"])
    def test_bad_paths_are_recorded_not_raised(self, path: str) -> None:
        reg = PluginRegistry()
        reg.load_paths([path])
        assert path in reg.load_errors
        assert reg.names() == []
