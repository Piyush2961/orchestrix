"""Thin synchronous client for the controller API, used by the ``orx`` CLI."""

from __future__ import annotations

from typing import Any

import httpx

from orchestrix.controller.schemas import RunAccepted, RunSummary, RunView, SubmitRun, WorkersView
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

    def submit(self, suite: Suite) -> RunAccepted:
        body = SubmitRun(suite=suite).model_dump(mode="json")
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

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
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
        return response.json()
