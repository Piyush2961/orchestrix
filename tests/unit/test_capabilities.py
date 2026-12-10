"""Worker capability tags (``orx worker --auto-tags``) and ``orx info``."""

from __future__ import annotations

import builtins
from typing import Any

import pytest
from typer.testing import CliRunner

from orchestrix.cli import app
from orchestrix.reporters.console import summarise_metrics
from orchestrix.worker import capabilities
from orchestrix.worker.capabilities import accelerator_tags, capability_tags, os_tag


def test_os_tag() -> None:
    assert os_tag("Windows") == "windows"
    assert os_tag("Linux") == "linux"
    assert os_tag("Darwin") == "macos"
    assert os_tag("FreeBSD") == "freebsd"


def test_accelerator_tags_skip_cpu_and_cloud() -> None:
    assert accelerator_tags(["DmlExecutionProvider", "CPUExecutionProvider"]) == ["directml"]
    assert accelerator_tags(["CUDAExecutionProvider", "TensorrtExecutionProvider"]) == [
        "cuda",
        "tensorrt",
    ]
    assert accelerator_tags(["AzureExecutionProvider", "CPUExecutionProvider"]) == []
    assert accelerator_tags(["SomethingNewExecutionProvider"]) == []


def test_capability_tags_on_this_machine() -> None:
    tags = capability_tags()
    assert tags[0] == os_tag()
    assert "cpu" not in tags


def test_without_onnxruntime_only_the_os(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = builtins.__import__

    def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "onnxruntime":
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    assert capabilities.capability_tags() == [os_tag()]


def test_orx_info() -> None:
    result = CliRunner().invoke(app, ["info"])
    assert result.exit_code == 0, result.output
    assert "onnxruntime" in result.output and "cpu (CPUExecutionProvider)" in result.output


def test_console_summarises_benchmarks() -> None:
    assert summarise_metrics({"p50_ms": 1.0, "p95_ms": 2.5}) == "p50_ms 1, p95_ms 2.50"
    per_batch = {"bs8.p95_ms": 9.0, "bs1.p95_ms": 1.25, "bs1.p50_ms": 1.0, "bs16.p95_ms": 20.0}
    assert summarise_metrics(per_batch) == "bs1 p95 1.25 ms, bs8 p95 9 ms, bs16 p95 20 ms"
