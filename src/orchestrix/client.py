"""Thin synchronous client for the controller API, used by the ``orx`` CLI."""

from __future__ import annotations

from typing import Any

import httpx

from orchestrix.controller.schemas import (
    AttemptRecord,
    BenchmarkPoint,
    FlakyTask,
    RunAccepted,
    RunHistory,
    RunSummary,
    RunView,
    SubmitRun,
    TaskHistory,
    WorkersView,
)
from orchestrix.models import Suite


class ControllerError(Exception):
    """The controller refused a request (4xx/5xx); ``detail`` is its explanation."""

    def __init__(self, status_code: int, detail: Any) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"{status_code}: {detail}")


class ControllerUnavailableError(Exception):
    """Nothing answered at the controller URL."""


class ControllerClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._http = httpx.Client(base_url=self.base_url, timeout=timeout_s, transport=transport)

    def __enter__(self) -> ControllerClient:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def submit(self, suite: Suite, *, commit: str | None = None) -> RunAccepted:
        body = SubmitRun(suite=suite, commit=commit).model_dump(mode="json")
        return RunAccepted.model_validate(self._request("POST", "/runs", json=body))

    def run(self, run_id: str) -> RunView:
        return RunView.model_validate(self._request("GET", f"/runs/{run_id}"))

    def runs(self, limit: int = 20) -> list[RunSummary]:
        data = self._request("GET", "/runs", params={"limit": limit})
        return [RunSummary.model_validate(item) for item in data]

    def cancel(self, run_id: str) -> RunView:
        return RunView.model_validate(self._request("POST", f"/runs/{run_id}/cancel"))

    def workers(self) -> list[str]:
        return WorkersView.model_validate(self._request("GET", "/workers")).workers

    # -- long-term storage ---------------------------------------------------------------------

    def attempts(self, run_id: str, *, task_id: str | None = None) -> list[AttemptRecord]:
        params = {"task_id": task_id} if task_id else {}
        data = self._request("GET", f"/runs/{run_id}/attempts", params=params)
        return [AttemptRecord.model_validate(item) for item in data]

    def log(self, run_id: str, task: str, *, attempt: int | None = None) -> str:
        params = {"attempt": attempt} if attempt is not None else {}
        text: str = self._request(
            "GET", f"/runs/{run_id}/tasks/{task}/log", params=params, as_text=True
        )
        return text

    def history_runs(self, *, suite: str | None = None, limit: int = 20) -> list[RunHistory]:
        params = _drop_none(suite=suite, limit=limit)
        data = self._request("GET", "/history/runs", params=params)
        return [RunHistory.model_validate(item) for item in data]

    def history_tasks(self, suite: str, name: str, *, limit: int = 20) -> list[TaskHistory]:
        params = {"suite": suite, "name": name, "limit": limit}
        data = self._request("GET", "/history/tasks", params=params)
        return [TaskHistory.model_validate(item) for item in data]

    def flaky(self, *, suite: str | None = None, window: int = 20) -> list[FlakyTask]:
        data = self._request("GET", "/history/flaky", params=_drop_none(suite=suite, window=window))
        return [FlakyTask.model_validate(item) for item in data]

    def benchmarks(
        self,
        model: str,
        *,
        provider: str | None = None,
        batch_size: int | None = None,
        limit: int = 30,
    ) -> list[BenchmarkPoint]:
        params = _drop_none(model=model, provider=provider, batch_size=batch_size, limit=limit)
        data = self._request("GET", "/history/benchmarks", params=params)
        return [BenchmarkPoint.model_validate(item) for item in data]

    def _request(self, method: str, path: str, *, as_text: bool = False, **kwargs: Any) -> Any:
        try:
            response = self._http.request(method, path, **kwargs)
        except httpx.TransportError as exc:
            raise ControllerUnavailableError(f"{self.base_url}: {exc}") from exc
        if response.is_error:
            try:
                detail = response.json().get("detail", response.text)
            except ValueError:
                detail = response.text
            raise ControllerError(response.status_code, detail)
        return response.text if as_text else response.json()


def _drop_none(**params: Any) -> dict[str, Any]:
    return {k: v for k, v in params.items() if v is not None}
