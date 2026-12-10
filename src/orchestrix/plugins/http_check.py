"""API health / contract check: one HTTP request, checked against expectations.

Passes when the status code matches and, if given, the body contains ``expect_text``, the JSON
body contains every key/value of ``expect_json`` (recursively; a subset match), and the
request took at most ``max_latency_ms``. Connection problems are ``error`` (retryable);
unmet expectations are ``failed``.
"""

from __future__ import annotations

import json
import time
from typing import Any, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field

from orchestrix.plugins.base import BasePlugin, PluginOutcome, tail


class HttpCheckParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: str
    method: Literal["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"] = "GET"
    headers: dict[str, str] = Field(default_factory=dict)
    json_body: Any = Field(default=None, alias="json")
    body: str | None = None
    expect_status: int | list[int] = 200
    expect_text: str | None = None
    expect_json: dict[str, Any] | None = None
    max_latency_ms: float | None = Field(default=None, gt=0)
    timeout_s: float = Field(default=10.0, gt=0)
    verify_tls: bool = True
    follow_redirects: bool = True


def json_subset_mismatch(expected: Any, actual: Any, path: str = "$") -> str | None:
    """Where ``actual`` doesn't contain ``expected`` (dicts: subset; other values: equal)."""
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return f"{path}: expected an object, got {type(actual).__name__}"
        for key, value in expected.items():
            if key not in actual:
                return f"{path}.{key}: missing"
            if (problem := json_subset_mismatch(value, actual[key], f"{path}.{key}")) is not None:
                return problem
        return None
    if expected != actual:
        return f"{path}: expected {expected!r}, got {actual!r}"
    return None


class HttpCheckPlugin(BasePlugin[HttpCheckParams]):
    name = "http_check"
    ParamsModel = HttpCheckParams

    def run(self, params: HttpCheckParams) -> PluginOutcome:
        wanted = (
            params.expect_status
            if isinstance(params.expect_status, list)
            else [params.expect_status]
        )
        started = time.perf_counter()
        try:
            with httpx.Client(
                timeout=params.timeout_s,
                verify=params.verify_tls,
                follow_redirects=params.follow_redirects,
            ) as client:
                response = client.request(
                    params.method,
                    params.url,
                    headers=params.headers,
                    json=params.json_body,
                    content=params.body,
                )
        except httpx.HTTPError as exc:
            return PluginOutcome(
                status="error", error=f"{params.method} {params.url}: {type(exc).__name__}: {exc}"
            )
        latency_ms = (time.perf_counter() - started) * 1000
        metrics = {
            "latency_ms": round(latency_ms, 3),
            "status_code": float(response.status_code),
            "bytes": float(len(response.content)),
        }
        summary = f"{params.method} {params.url} -> {response.status_code} in {latency_ms:.1f} ms"
        out = tail(summary + "\n\n" + response.text)

        problems: list[str] = []
        if response.status_code not in wanted:
            problems.append(f"status {response.status_code}, expected {_one_of(wanted)}")
        if params.expect_text is not None and params.expect_text not in response.text:
            problems.append(f"body does not contain {params.expect_text!r}")
        if params.expect_json is not None:
            try:
                data = response.json()
            except (json.JSONDecodeError, ValueError):
                problems.append("body is not JSON")
            else:
                if (where := json_subset_mismatch(params.expect_json, data)) is not None:
                    problems.append(f"JSON mismatch at {where}")
        if params.max_latency_ms is not None and latency_ms > params.max_latency_ms:
            problems.append(f"took {latency_ms:.1f} ms > max {params.max_latency_ms:g} ms")

        return PluginOutcome(
            status="failed" if problems else "passed",
            metrics=metrics,
            labels={"url": params.url, "method": params.method},
            stdout_tail=out,
            error="; ".join(problems) or None,
        )


def _one_of(codes: list[int]) -> str:
    return str(codes[0]) if len(codes) == 1 else "one of " + ", ".join(map(str, codes))
