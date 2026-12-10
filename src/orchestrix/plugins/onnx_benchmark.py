"""ONNX Runtime latency/throughput benchmark, with a p95 regression gate.

For each batch size: build random inputs that match the model's declared inputs, run
``warmup`` untimed inferences (lazy initialisation, kernel selection, caches), then time
``iterations`` runs with ``perf_counter_ns``. Reports percentiles rather than only the mean,
because tail latency is what users feel and what regressions show up in first.

Metrics (per batch size; prefixed ``bs<N>.`` when several are measured)::

    p50_ms  p95_ms  p99_ms  mean_ms  min_ms  max_ms  throughput_ips   (inferences/items per s)

Labels: ``model``, ``provider`` (the execution provider that actually ran it: ``cpu``,
``directml``, ``cuda``, ...), ``execution_provider`` (its full name), ``onnxruntime``, ``os``,
``cpu``, ``device`` and, for one batch size, ``batch_size``. SQL storage turns these into
``benchmarks`` rows for trend queries.

The task **fails** if ``max_p95_ms`` is set and any batch size's p95 exceeds it (the
performance regression gate), and **errors** if the requested execution provider isn't
available, unless ``allow_fallback`` (a benchmark that silently ran on the CPU would be
misleading).

Requires the ``onnx`` extra: ``pip install orchestrix[onnx]`` (``onnxruntime``, or
``onnxruntime-directml`` on Windows, plus NumPy). Those are imported only when a task runs, so
workers without them can still run every other plugin.
"""

from __future__ import annotations

import platform
import statistics
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from orchestrix.plugins.base import BasePlugin, PluginOutcome

if TYPE_CHECKING:
    import numpy as np

#: Friendly names for execution providers (and the label stored for each).
PROVIDER_ALIASES: dict[str, str] = {
    "cpu": "CPUExecutionProvider",
    "directml": "DmlExecutionProvider",
    "dml": "DmlExecutionProvider",
    "cuda": "CUDAExecutionProvider",
    "tensorrt": "TensorrtExecutionProvider",
    "coreml": "CoreMLExecutionProvider",
    "qnn": "QNNExecutionProvider",
    "openvino": "OpenVINOExecutionProvider",
    "rocm": "ROCMExecutionProvider",
}
SHORT_NAMES: dict[str, str] = {
    "CPUExecutionProvider": "cpu",
    "DmlExecutionProvider": "directml",
    "CUDAExecutionProvider": "cuda",
    "TensorrtExecutionProvider": "tensorrt",
    "CoreMLExecutionProvider": "coreml",
    "QNNExecutionProvider": "qnn",
    "OpenVINOExecutionProvider": "openvino",
    "ROCMExecutionProvider": "rocm",
}
#: ONNX tensor element types -> NumPy dtype names.
DTYPES: dict[str, str] = {
    "tensor(float)": "float32",
    "tensor(float16)": "float16",
    "tensor(double)": "float64",
    "tensor(int64)": "int64",
    "tensor(int32)": "int32",
    "tensor(int16)": "int16",
    "tensor(int8)": "int8",
    "tensor(uint8)": "uint8",
    "tensor(bool)": "bool",
}


def full_provider_name(name: str) -> str:
    return PROVIDER_ALIASES.get(name.lower(), name)


def short_provider_name(name: str) -> str:
    return SHORT_NAMES.get(name, name.removesuffix("ExecutionProvider").lower())


class OnnxBenchmarkParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_path: str = Field(description="Path to the .onnx file (relative to the worker's cwd)")
    providers: list[str] = Field(
        default_factory=lambda: ["cpu"],
        min_length=1,
        description="Execution providers in priority order: names (DmlExecutionProvider) or "
        "aliases (cpu, directml, cuda, coreml, qnn, openvino). The first is the one measured.",
    )
    allow_fallback: bool = Field(
        default=False,
        description="Run on the next available provider when the first isn't available "
        "(the result's 'provider' label says which ran) instead of erroring.",
    )
    batch_sizes: list[int] = Field(default_factory=lambda: [1], min_length=1)
    warmup: int = Field(default=10, ge=0)
    iterations: int = Field(default=100, ge=1)
    max_p95_ms: float | None = Field(default=None, gt=0)
    #: Sizes for symbolic dimensions other than the batch one (e.g. {"input": [3, 224, 224]}),
    #: by input name, without the batch dimension. Unknown symbolic dims default to 1.
    input_shapes: dict[str, list[int]] = Field(default_factory=dict)
    intra_op_threads: int | None = Field(default=None, ge=1)
    graph_optimization: Literal["disable", "basic", "extended", "all"] = "all"
    seed: int = 0

    @field_validator("batch_sizes")
    @classmethod
    def _positive_unique(cls, v: list[int]) -> list[int]:
        if any(b < 1 for b in v):
            raise ValueError("batch sizes must be >= 1")
        return list(dict.fromkeys(v))


class ProviderUnavailableError(RuntimeError):
    pass


def percentile(sorted_ms: list[float], q: float) -> float:
    """Linear-interpolated percentile (``q`` in 0..100) of an already sorted list."""
    if not sorted_ms:
        raise ValueError("no samples")
    pos = (len(sorted_ms) - 1) * q / 100
    lo = int(pos)
    hi = min(lo + 1, len(sorted_ms) - 1)
    return sorted_ms[lo] + (sorted_ms[hi] - sorted_ms[lo]) * (pos - lo)


def summarise(samples_ms: list[float], batch_size: int) -> dict[str, float]:
    ordered = sorted(samples_ms)
    mean = statistics.fmean(ordered)
    return {
        "p50_ms": round(percentile(ordered, 50), 4),
        "p95_ms": round(percentile(ordered, 95), 4),
        "p99_ms": round(percentile(ordered, 99), 4),
        "mean_ms": round(mean, 4),
        "min_ms": round(ordered[0], 4),
        "max_ms": round(ordered[-1], 4),
        "throughput_ips": round(batch_size * 1000 / mean, 2) if mean > 0 else 0.0,
    }


def system_labels() -> dict[str, str]:
    cpu = platform.processor() or platform.machine()
    return {
        "os": f"{platform.system()} {platform.release()}".strip(),
        "cpu": cpu,
        "machine": platform.machine(),
        "python": platform.python_version(),
    }


class OnnxBenchmarkPlugin(BasePlugin[OnnxBenchmarkParams]):
    name = "onnx_benchmark"
    ParamsModel = OnnxBenchmarkParams

    def run(self, params: OnnxBenchmarkParams) -> PluginOutcome:
        try:
            import numpy as np
            import onnxruntime as ort
        except ImportError as exc:
            return PluginOutcome(
                status="error",
                error=f"onnx_benchmark needs ONNX Runtime and NumPy on this worker "
                f"(pip install 'orchestrix[onnx]'): {exc}",
            )

        model = Path(params.model_path)
        if not model.is_absolute():
            model = self.ctx.workdir / model
        if not model.is_file():
            return PluginOutcome(status="error", error=f"model not found: {model}")

        try:
            session = self._session(ort, model, params)
        except ProviderUnavailableError as exc:
            return PluginOutcome(status="error", error=str(exc))

        used = session.get_providers()[0]
        rng = np.random.default_rng(params.seed)
        metrics: dict[str, float] = {}
        lines = [
            f"model {model.name} on {used} (onnxruntime {ort.__version__})",
            f"warmup {params.warmup}, iterations {params.iterations}",
        ]
        breaches: list[str] = []
        for batch in params.batch_sizes:
            feeds = self._inputs(np, session, batch, params, rng)
            for _ in range(params.warmup):
                session.run(None, feeds)
            samples: list[float] = []
            for _ in range(params.iterations):
                t0 = time.perf_counter_ns()
                session.run(None, feeds)
                samples.append((time.perf_counter_ns() - t0) / 1e6)
            stats = summarise(samples, batch)
            prefix = f"bs{batch}." if len(params.batch_sizes) > 1 else ""
            metrics.update({prefix + k: v for k, v in stats.items()})
            lines.append(
                f"batch {batch:>3}: p50 {stats['p50_ms']:.3f} ms  p95 {stats['p95_ms']:.3f} ms  "
                f"p99 {stats['p99_ms']:.3f} ms  {stats['throughput_ips']:,.1f} items/s"
            )
            if params.max_p95_ms is not None and stats["p95_ms"] > params.max_p95_ms:
                breaches.append(
                    f"batch {batch}: p95 {stats['p95_ms']:.3f} ms > max {params.max_p95_ms:g} ms"
                )

        labels = {
            "model": model.stem,
            "provider": short_provider_name(used),
            "execution_provider": used,
            "onnxruntime": ort.__version__,
            "device": ort.get_device(),
            **system_labels(),
        }
        if len(params.batch_sizes) == 1:
            labels["batch_size"] = str(params.batch_sizes[0])
        if breaches:
            lines.append("REGRESSION GATE FAILED: " + "; ".join(breaches))
        return PluginOutcome(
            status="failed" if breaches else "passed",
            metrics=metrics,
            labels=labels,
            stdout_tail="\n".join(lines),
            error=("p95 regression: " + "; ".join(breaches)) if breaches else None,
        )

    # -- helpers --------------------------------------------------------------------------------

    def _session(self, ort: Any, model: Path, params: OnnxBenchmarkParams) -> Any:
        requested = [full_provider_name(p) for p in params.providers]
        available = ort.get_available_providers()
        if requested[0] not in available and not params.allow_fallback:
            hint = ""
            if requested[0] == "DmlExecutionProvider":
                hint = " (DirectML needs Windows and onnxruntime-directml)"
            raise ProviderUnavailableError(
                f"{requested[0]} is not available on this worker{hint}; "
                f"available: {', '.join(available)}. Set allow_fallback: true to run anyway."
            )
        providers = [p for p in requested if p in available] or ["CPUExecutionProvider"]

        opts = ort.SessionOptions()
        opts.graph_optimization_level = {
            "disable": ort.GraphOptimizationLevel.ORT_DISABLE_ALL,
            "basic": ort.GraphOptimizationLevel.ORT_ENABLE_BASIC,
            "extended": ort.GraphOptimizationLevel.ORT_ENABLE_EXTENDED,
            "all": ort.GraphOptimizationLevel.ORT_ENABLE_ALL,
        }[params.graph_optimization]
        if params.intra_op_threads:
            opts.intra_op_num_threads = params.intra_op_threads
        if "DmlExecutionProvider" in providers:
            # DirectML doesn't support memory patterns or parallel execution.
            opts.enable_mem_pattern = False
            opts.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        opts.log_severity_level = 3  # errors only: keep the task output readable
        session = ort.InferenceSession(str(model), sess_options=opts, providers=providers)
        # A provider can be installed yet unusable (DirectML without a DirectX 12 device, CUDA
        # without a driver); ORT then quietly runs on the next one. That isn't a benchmark of
        # what was asked for.
        used = session.get_providers()[0]
        if used != requested[0] and not params.allow_fallback:
            raise ProviderUnavailableError(
                f"{requested[0]} failed to initialise on this worker (no compatible device?); "
                f"onnxruntime fell back to {used}. Set allow_fallback: true to run anyway."
            )
        return session

    def _inputs(
        self,
        np: Any,
        session: Any,
        batch: int,
        params: OnnxBenchmarkParams,
        rng: np.random.Generator,
    ) -> dict[str, Any]:
        feeds: dict[str, Any] = {}
        for inp in session.get_inputs():
            shape = self._shape(inp.name, list(inp.shape), batch, params)
            dtype = DTYPES.get(inp.type)
            if dtype is None:
                raise ValueError(f"input {inp.name!r} has unsupported type {inp.type}")
            if dtype == "bool":
                feeds[inp.name] = rng.random(shape) < 0.5
            elif dtype.startswith(("int", "uint")):
                feeds[inp.name] = rng.integers(0, 100, size=shape).astype(dtype)
            else:
                feeds[inp.name] = rng.standard_normal(shape).astype(dtype)
        return feeds

    @staticmethod
    def _shape(name: str, dims: list[Any], batch: int, params: OnnxBenchmarkParams) -> list[int]:
        """Concrete shape: the first dim is the batch; other symbolic dims from input_shapes."""
        if not dims:
            return []
        override = params.input_shapes.get(name)
        if override is not None:
            if len(override) != len(dims) - 1:
                raise ValueError(
                    f"input_shapes[{name!r}] has {len(override)} dims; the model's input has "
                    f"{len(dims)} including the batch dimension"
                )
            return [batch, *override]
        rest = [d if isinstance(d, int) and d > 0 else 1 for d in dims[1:]]
        first = dims[0]
        if isinstance(first, int) and first > 0 and first != batch:
            raise ValueError(
                f"input {name!r} has a fixed batch dimension of {first}; "
                f"batch size {batch} can't be used with this model"
            )
        return [batch, *rest]
