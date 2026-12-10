"""``pytest`` plugin: run a pytest target in a child interpreter and parse its JUnit XML."""

from __future__ import annotations

import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from orchestrix.plugins._proc import run_command
from orchestrix.plugins.base import BasePlugin, PluginOutcome, tail

# pytest exit codes: https://docs.pytest.org/en/stable/reference/exit-codes.html
EXIT_OK, EXIT_TESTS_FAILED, EXIT_NO_TESTS = 0, 1, 5


class PytestParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = Field(min_length=1, description="File, directory or node id to run")
    markers: str | None = Field(default=None, description="Passed to `-m`")
    keyword: str | None = Field(default=None, description="Passed to `-k`")
    cwd: str | None = None
    python: str | None = Field(default=None, description="Interpreter; defaults to the current one")
    extra_args: list[str] = Field(default_factory=list)


class PytestPlugin(BasePlugin[PytestParams]):
    name = "pytest"
    ParamsModel = PytestParams

    def run(self, params: PytestParams) -> PluginOutcome:
        cwd = self.ctx.workdir / params.cwd if params.cwd else self.ctx.workdir
        with tempfile.TemporaryDirectory(prefix="orx-pytest-") as tmp:
            junit = Path(tmp) / "junit.xml"
            args = [
                params.python or sys.executable,
                "-m",
                "pytest",
                params.path,
                f"--junitxml={junit}",
                "-p",
                "no:cacheprovider",
                "-q",
            ]
            if params.markers:
                args += ["-m", params.markers]
            if params.keyword:
                args += ["-k", params.keyword]
            args += params.extra_args

            res = run_command(args, cwd=cwd, timeout=self.ctx.timeout_s)
            metrics = parse_junit(junit) if junit.exists() else {}

        output = tail(res.output)
        if res.timed_out:
            return PluginOutcome(
                status="timeout",
                metrics=metrics,
                stdout_tail=output,
                error=f"pytest exceeded {self.ctx.timeout_s}s",
            )
        assert res.returncode is not None
        metrics["exit_code"] = float(res.returncode)
        match res.returncode:
            case 0:
                return PluginOutcome(status="passed", metrics=metrics, stdout_tail=output)
            case 1:
                failed = int(metrics.get("failures", 0) + metrics.get("errors", 0))
                return PluginOutcome(
                    status="failed",
                    metrics=metrics,
                    stdout_tail=output,
                    error=f"{failed} test(s) failed",
                )
            case 5:
                return PluginOutcome(
                    status="skipped",
                    metrics=metrics,
                    stdout_tail=output,
                    error="no tests collected",
                )
            case code:
                # 2 interrupted, 3 internal error, 4 usage error: infrastructure, not test failure
                return PluginOutcome(
                    status="error",
                    metrics=metrics,
                    stdout_tail=output,
                    error=f"pytest exited with code {code}",
                )


def parse_junit(path: Path) -> dict[str, float]:
    """Sum the counters of every <testsuite> in a JUnit XML file we just generated."""
    root = ET.parse(path).getroot()  # trusted: file produced by our own pytest child
    suites = [root] if root.tag == "testsuite" else root.findall("testsuite")
    totals = {"tests": 0.0, "failures": 0.0, "errors": 0.0, "skipped": 0.0, "duration_s": 0.0}
    for s in suites:
        for key in ("tests", "failures", "errors", "skipped"):
            totals[key] += float(s.get(key, 0))
        totals["duration_s"] += float(s.get("time", 0))
    totals["passed"] = totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]
    return totals
