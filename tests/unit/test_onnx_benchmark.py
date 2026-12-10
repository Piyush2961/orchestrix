"""The ONNX Runtime benchmark plugin, on the CPU provider (available everywhere)."""

from __future__ import annotations

import builtins
import importlib.util
from pathlib import Path
from typing import Any

import onnx
import pytest
from onnx import TensorProto, helper

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.plugins.base import PluginContext
from orchestrix.plugins.onnx_benchmark import (
    OnnxBenchmarkParams,
    OnnxBenchmarkPlugin,
    full_provider_name,
    percentile,
    short_provider_name,
    summarise,
)
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.storage.benchmarks import extract

ROOT = Path(__file__).resolve().parents[2]
TINY_CNN = ROOT / "examples" / "models" / "tiny_cnn.onnx"


def load_make_model() -> Any:
    """examples/models/make_model.py (a script, not part of the package)."""
    spec = importlib.util.spec_from_file_location("make_model", TINY_CNN.with_name("make_model.py"))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(params: dict[str, Any], workdir: Path = ROOT) -> TaskResult:
    spec = TaskSpec(run_id="r", plugin="onnx_benchmark", params=params)
    plugin = OnnxBenchmarkPlugin(PluginContext.for_task(spec, "w", workdir=workdir))
    return plugin.execute(params)


@pytest.fixture(scope="module")
def add_model(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """y = a + b over int64 inputs with a symbolic, non-batch dimension."""
    graph = helper.make_graph(
        [helper.make_node("Add", ["a", "b"], ["y"])],
        "add",
        [
            helper.make_tensor_value_info("a", TensorProto.INT64, ["n", "width"]),
            helper.make_tensor_value_info("b", TensorProto.INT64, ["n", "width"]),
        ],
        [helper.make_tensor_value_info("y", TensorProto.INT64, ["n", "width"])],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 8
    path = tmp_path_factory.mktemp("models") / "add.onnx"
    onnx.save(model, path)
    return path


def test_percentile_interpolates() -> None:
    data = [1.0, 2.0, 3.0, 4.0, 5.0]
    assert percentile(data, 0) == 1.0
    assert percentile(data, 50) == 3.0
    assert percentile(data, 95) == pytest.approx(4.8)
    assert percentile(data, 100) == 5.0
    assert percentile([7.0], 99) == 7.0
    with pytest.raises(ValueError):
        percentile([], 50)


def test_summarise() -> None:
    stats = summarise([2.0, 4.0, 6.0, 8.0], batch_size=4)
    assert stats["p50_ms"] == 5.0 and stats["mean_ms"] == 5.0
    assert stats["min_ms"] == 2.0 and stats["max_ms"] == 8.0
    assert stats["throughput_ips"] == 800.0  # 4 items per 5 ms


def test_provider_names() -> None:
    assert full_provider_name("directml") == full_provider_name("DML") == "DmlExecutionProvider"
    assert full_provider_name("MyCustomExecutionProvider") == "MyCustomExecutionProvider"
    assert short_provider_name("DmlExecutionProvider") == "directml"
    assert short_provider_name("MyCustomExecutionProvider") == "mycustom"


def test_params_validation() -> None:
    p = OnnxBenchmarkParams.model_validate({"model_path": "m.onnx", "batch_sizes": [1, 8, 1]})
    assert p.batch_sizes == [1, 8] and p.providers == ["cpu"]
    bad_params: list[dict[str, Any]] = [
        {"batch_sizes": [0]},
        {"iterations": 0},
        {"providers": []},
        {"nope": 1},
    ]
    for bad in bad_params:
        with pytest.raises(ValueError):
            OnnxBenchmarkParams.model_validate({"model_path": "m.onnx", **bad})


def test_registered_as_entry_point() -> None:
    assert "onnx_benchmark" in PluginRegistry.from_entry_points()


def test_example_model_is_reproducible(tmp_path: Path) -> None:
    rebuilt = tmp_path / "tiny_cnn.onnx"
    onnx.save(load_make_model().build(), rebuilt)
    assert rebuilt.read_bytes() == TINY_CNN.read_bytes()


def test_benchmark_on_cpu_reports_latency_and_labels() -> None:
    r = run({"model_path": "examples/models/tiny_cnn.onnx", "warmup": 1, "iterations": 5})
    assert r.status == "passed", r.error
    assert set(r.metrics) == {
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "mean_ms",
        "min_ms",
        "max_ms",
        "throughput_ips",
    }
    assert 0 < r.metrics["min_ms"] <= r.metrics["p50_ms"] <= r.metrics["p95_ms"]
    assert r.metrics["p95_ms"] <= r.metrics["p99_ms"] <= r.metrics["max_ms"]
    assert r.labels["model"] == "tiny_cnn"
    assert r.labels["provider"] == "cpu"
    assert r.labels["execution_provider"] == "CPUExecutionProvider"
    assert r.labels["batch_size"] == "1"
    assert {"os", "cpu", "onnxruntime", "device"} <= set(r.labels)
    assert "tiny_cnn.onnx on CPUExecutionProvider" in r.stdout_tail

    rows = extract(r, {"model_path": "examples/models/tiny_cnn.onnx"}, "onnx_benchmark")
    assert [(b.model, b.provider, b.batch_size) for b in rows] == [("tiny_cnn", "cpu", 1)]


def test_several_batch_sizes_are_prefixed() -> None:
    r = run(
        {
            "model_path": str(TINY_CNN),
            "batch_sizes": [1, 2],
            "warmup": 0,
            "iterations": 3,
            "providers": ["CPUExecutionProvider"],
        }
    )
    assert r.status == "passed", r.error
    assert {"bs1.p95_ms", "bs2.p95_ms", "bs2.throughput_ips"} <= set(r.metrics)
    assert "p95_ms" not in r.metrics and "batch_size" not in r.labels
    rows = extract(r, {}, "onnx_benchmark")
    assert sorted(b.batch_size for b in rows) == [1, 2]


def test_regression_gate_fails_the_task() -> None:
    r = run({"model_path": str(TINY_CNN), "iterations": 3, "max_p95_ms": 0.0001})
    assert r.status == "failed"
    assert r.error is not None and r.error.startswith("p95 regression: batch 1: p95")
    assert "REGRESSION GATE FAILED" in r.stdout_tail
    assert r.metrics["p95_ms"] > 0.0001  # the numbers are still reported

    ok = run({"model_path": str(TINY_CNN), "iterations": 3, "max_p95_ms": 60_000})
    assert ok.status == "passed"


def test_unavailable_provider_is_an_error_unless_fallback_allowed() -> None:
    # TensorRT needs the onnxruntime-gpu build plus NVIDIA libraries: absent everywhere we test.
    r = run({"model_path": str(TINY_CNN), "providers": ["tensorrt", "cpu"], "iterations": 2})
    assert r.status == "error"
    assert r.error is not None and "TensorrtExecutionProvider is not available" in r.error

    fallback = run(
        {
            "model_path": str(TINY_CNN),
            "providers": ["tensorrt", "cpu"],
            "allow_fallback": True,
            "iterations": 2,
        }
    )
    assert fallback.status == "passed"
    assert fallback.labels["provider"] == "cpu"  # honest about what actually ran


def test_integer_inputs_and_symbolic_dims(add_model: Path) -> None:
    r = run({"model_path": str(add_model), "batch_sizes": [3], "iterations": 2})
    assert r.status == "passed", r.error
    shaped = run(
        {"model_path": str(add_model), "input_shapes": {"a": [16], "b": [16]}, "iterations": 2}
    )
    assert shaped.status == "passed", shaped.error
    wrong = run({"model_path": str(add_model), "input_shapes": {"a": [16, 2]}, "iterations": 1})
    assert wrong.status == "error" and "input_shapes['a'] has 2 dims" in (wrong.error or "")


def test_fixed_batch_dimension_is_respected(tmp_path: Path) -> None:
    graph = helper.make_graph(
        [helper.make_node("Relu", ["x"], ["y"])],
        "fixed",
        [helper.make_tensor_value_info("x", TensorProto.FLOAT, [1, 4])],
        [helper.make_tensor_value_info("y", TensorProto.FLOAT, [1, 4])],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 8
    path = tmp_path / "fixed.onnx"
    onnx.save(model, path)
    assert run({"model_path": str(path), "iterations": 2}).status == "passed"
    r = run({"model_path": str(path), "batch_sizes": [4], "iterations": 2})
    assert r.status == "error" and "fixed batch dimension of 1" in (r.error or "")


def test_missing_model_and_relative_paths(tmp_path: Path) -> None:
    r = run({"model_path": "nope.onnx"}, workdir=tmp_path)
    assert r.status == "error" and r.error == f"model not found: {tmp_path / 'nope.onnx'}"


def test_without_onnxruntime(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = builtins.__import__

    def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "onnxruntime":
            raise ImportError("No module named 'onnxruntime'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    r = run({"model_path": str(TINY_CNN)})
    assert r.status == "error"
    assert "pip install 'orchestrix[onnx]'" in (r.error or "")


def test_provider_that_fails_to_initialise_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """DirectML installed but no usable GPU: ORT silently falls back to CPU. Don't pass that off."""
    import onnxruntime as ort

    real_session = ort.InferenceSession

    def no_device_session(path: str, sess_options: Any = None, providers: Any = None) -> Any:
        return real_session(path, sess_options=sess_options, providers=["CPUExecutionProvider"])

    monkeypatch.setattr(
        ort, "get_available_providers", lambda: ["DmlExecutionProvider", "CPUExecutionProvider"]
    )
    monkeypatch.setattr(ort, "InferenceSession", no_device_session)

    r = run({"model_path": str(TINY_CNN), "providers": ["directml", "cpu"], "iterations": 2})
    assert r.status == "error"
    assert r.error is not None and "DmlExecutionProvider failed to initialise" in r.error

    fallback = run(
        {
            "model_path": str(TINY_CNN),
            "providers": ["directml"],
            "allow_fallback": True,
            "iterations": 2,
        }
    )
    assert fallback.status == "passed", fallback.error
    assert fallback.labels["provider"] == "cpu"
