"""Pull benchmark numbers out of a task result's metrics, for the SQL ``benchmarks`` table.

A plugin reports latency metrics either for one batch size::

    metrics = {"p50_ms": 1.2, "p95_ms": 1.9, ...}

or per batch size, with a ``bs<N>.`` prefix::

    metrics = {"bs1.p50_ms": 1.2, "bs1.p95_ms": 1.9, "bs8.p50_ms": 6.0, ...}

The model and execution provider come from ``labels`` (``model``, ``provider``) or, failing
that, from the task's params (``model`` / ``model_path``, ``batch_size``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import PurePath
from typing import Any

from orchestrix.models import TaskResult

FIELDS = ("p50_ms", "p95_ms", "p99_ms", "mean_ms", "throughput_ips")
_KEY = re.compile(r"^(?:bs(?P<bs>\d+)\.)?(?P<field>" + "|".join(FIELDS) + r")$")


@dataclass(frozen=True)
class Benchmark:
    model: str
    provider: str
    batch_size: int
    p50_ms: float | None = None
    p95_ms: float | None = None
    p99_ms: float | None = None
    mean_ms: float | None = None
    throughput_ips: float | None = None


def _int(value: Any, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _model_name(result: TaskResult, params: dict[str, Any], plugin: str) -> str:
    if model := result.labels.get("model"):
        return model
    for key in ("model", "model_path"):
        if isinstance(value := params.get(key), str) and value:
            return PurePath(value.replace("\\", "/")).stem
    return plugin


def extract(result: TaskResult, params: dict[str, Any], plugin: str) -> list[Benchmark]:
    """Benchmark rows in ``result``, one per batch size; empty if it has no latency metrics."""
    default_bs = _int(result.labels.get("batch_size", params.get("batch_size")), 1)
    by_bs: dict[int, dict[str, float]] = {}
    for key, value in result.metrics.items():
        if m := _KEY.match(key):
            bs = int(m["bs"]) if m["bs"] else default_bs
            by_bs.setdefault(bs, {})[m["field"]] = value
    model = _model_name(result, params, plugin)
    provider = result.labels.get("provider", "unknown")
    return [
        Benchmark(model=model, provider=provider, batch_size=bs, **fields)
        for bs, fields in sorted(by_bs.items())
        if "p50_ms" in fields or "p95_ms" in fields
    ]
