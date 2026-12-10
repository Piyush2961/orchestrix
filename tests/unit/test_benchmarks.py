from __future__ import annotations

from datetime import UTC, datetime

from orchestrix.models import TaskResult
from orchestrix.storage.benchmarks import Benchmark, extract

NOW = datetime(2026, 12, 1, tzinfo=UTC)


def result(metrics: dict[str, float], labels: dict[str, str] | None = None) -> TaskResult:
    return TaskResult(
        task_id="t",
        run_id="r",
        status="passed",
        started_at=NOW,
        finished_at=NOW,
        worker_id="w",
        metrics=metrics,
        labels=labels or {},
    )


def test_flat_metrics_make_one_row_with_labels() -> None:
    r = result(
        {"p50_ms": 1.5, "p95_ms": 2.5, "throughput_ips": 600.0, "tests": 3},
        {"model": "squeezenet", "provider": "DmlExecutionProvider", "batch_size": "4"},
    )
    assert extract(r, {}, "onnx_benchmark") == [
        Benchmark(
            model="squeezenet",
            provider="DmlExecutionProvider",
            batch_size=4,
            p50_ms=1.5,
            p95_ms=2.5,
            throughput_ips=600.0,
        )
    ]


def test_batch_prefixed_metrics_make_a_row_per_batch_size() -> None:
    r = result({"bs8.p50_ms": 6.0, "bs1.p50_ms": 1.0, "bs1.p95_ms": 1.4, "bs8.p99_ms": 9.0})
    rows = extract(r, {"model_path": "C:\\models\\resnet50.onnx"}, "onnx_benchmark")
    assert [(b.model, b.provider, b.batch_size, b.p50_ms) for b in rows] == [
        ("resnet50", "unknown", 1, 1.0),
        ("resnet50", "unknown", 8, 6.0),
    ]


def test_falls_back_to_params_then_plugin_name() -> None:
    [row] = extract(result({"p95_ms": 3.0}), {"batch_size": 2}, "my_bench")
    assert (row.model, row.batch_size) == ("my_bench", 2)


def test_results_without_latency_metrics_have_no_benchmarks() -> None:
    assert extract(result({"tests": 10, "passed": 10}), {}, "pytest") == []
    assert extract(result({"bs1.throughput_ips": 10}), {}, "x") == []  # no latency
