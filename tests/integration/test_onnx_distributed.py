"""Phase 8 acceptance: ONNX benchmarks run on (auto-tagged) workers, the regression gate fails
the run, and latency lands in SQL for trend queries.

The DirectML half runs on a Windows worker; CI's windows-latest job covers it (see README).
"""

from __future__ import annotations

import subprocess
import sys
import xml.etree.ElementTree as ET
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from orchestrix.worker.capabilities import os_tag
from tests.integration.conftest import ROOT

pytestmark = [pytest.mark.integration, pytest.mark.slow]

MODEL = str(ROOT / "examples" / "models" / "tiny_cnn.onnx")


def orx(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "orchestrix", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.usefixtures("controller")
def test_benchmarks_route_by_capability_gate_and_land_in_sql(
    tmp_path: Path,
    worker_env: dict[str, str],
    spawn_worker: Callable[..., subprocess.Popen[bytes]],
) -> None:
    suite = tmp_path / "bench.yaml"
    suite.write_text(
        yaml.safe_dump(
            {
                "name": "bench-it",
                "sharding": "by_tag",
                "defaults": {"max_retries": 0, "timeout_s": 120},
                "tasks": [
                    {
                        "name": "on-this-os",
                        "plugin": "onnx_benchmark",
                        "tags": [os_tag()],  # only an auto-tagged worker reads this stream
                        "params": {"model_path": MODEL, "batch_sizes": [1, 2], "iterations": 20},
                    },
                    {
                        "name": "gate",
                        "plugin": "onnx_benchmark",
                        "params": {"model_path": MODEL, "iterations": 10, "max_p95_ms": 0.0001},
                    },
                ],
            }
        )
    )
    spawn_worker("bench-w1", "--auto-tags")
    junit = tmp_path / "junit.xml"
    result = orx(worker_env, "run", str(suite), "--commit", "b" * 40, "--junit", str(junit))
    out = result.stdout + result.stderr
    assert result.returncode == 1, out  # the gate failed the run
    assert "2 tasks: 1 passed, 1 failed" in out
    assert "p95 regression" in out

    cases = {c.get("name"): c for c in ET.parse(junit).getroot().iter("testcase")}
    assert cases["gate"].find("failure") is not None
    assert "label provider: cpu" in (cases["on-this-os"].findtext("system-out") or "")

    history = orx(worker_env, "history", "bench", "tiny_cnn", "--provider", "cpu")
    assert history.returncode == 0, history.stdout + history.stderr
    # on-this-os: batch 1 and 2; gate: batch 1.
    rows = [line for line in history.stdout.splitlines() if "bbbbbbbb" in line or " cpu " in line]
    assert len(rows) == 3, history.stdout
