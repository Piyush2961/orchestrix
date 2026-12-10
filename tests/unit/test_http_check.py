"""The http_check plugin against a real local HTTP server."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.plugins.base import PluginContext
from orchestrix.plugins.http_check import HttpCheckPlugin, json_subset_mismatch


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args: Any) -> None:  # keep test output quiet
        pass

    def _send(self, code: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/health":
            self._send(200, json.dumps({"status": "ok", "queue": True, "n": [1, 2]}).encode())
        elif self.path == "/slow":
            time.sleep(0.2)
            self._send(200, b"{}")
        elif self.path == "/text":
            self._send(200, b"hello orchestrix", "text/plain")
        else:
            self._send(404, b'{"detail": "not found"}')

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length) or b"null")
        self._send(201, json.dumps({"echo": data, "auth": self.headers.get("X-Token")}).encode())


@pytest.fixture(scope="module")
def server() -> Iterator[str]:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def check(params: dict[str, Any]) -> TaskResult:
    spec = TaskSpec(run_id="r", plugin="http_check", params=params)
    return HttpCheckPlugin(PluginContext.for_task(spec, "w")).execute(params)


def test_passes_on_expected_status_and_json(server: str) -> None:
    r = check({"url": f"{server}/health", "expect_json": {"status": "ok"}})
    assert r.status == "passed", r.error
    assert r.metrics["status_code"] == 200 and r.metrics["latency_ms"] > 0
    assert r.labels == {"url": f"{server}/health", "method": "GET"}
    assert '"status": "ok"' in r.stdout_tail


def test_wrong_status_fails(server: str) -> None:
    r = check({"url": f"{server}/missing"})
    assert r.status == "failed" and r.error == "status 404, expected 200"
    r = check({"url": f"{server}/missing", "expect_status": [200, 404]})
    assert r.status == "passed"


def test_json_and_text_expectations(server: str) -> None:
    r = check({"url": f"{server}/health", "expect_json": {"queue": False}})
    assert r.status == "failed" and r.error == "JSON mismatch at $.queue: expected False, got True"
    r = check({"url": f"{server}/text", "expect_json": {"a": 1}})
    assert r.error == "body is not JSON"
    assert check({"url": f"{server}/text", "expect_text": "orchestrix"}).status == "passed"
    r = check({"url": f"{server}/text", "expect_text": "nope", "expect_status": 500})
    assert r.error == "status 200, expected 500; body does not contain 'nope'"


def test_latency_budget(server: str) -> None:
    r = check({"url": f"{server}/slow", "max_latency_ms": 50})
    assert r.status == "failed" and "> max 50 ms" in (r.error or "")


def test_post_with_json_and_headers(server: str) -> None:
    r = check(
        {
            "url": f"{server}/items",
            "method": "POST",
            "json": {"name": "x"},
            "headers": {"X-Token": "t0k"},
            "expect_status": 201,
            "expect_json": {"echo": {"name": "x"}, "auth": "t0k"},
        }
    )
    assert r.status == "passed", r.error


def test_connection_refused_is_a_retryable_error() -> None:
    r = check({"url": "http://127.0.0.1:9/health", "timeout_s": 2})
    assert r.status == "error" and r.is_retryable
    # Linux/macOS refuse at once; Windows retries the SYN and gives up at the timeout.
    assert "ConnectError" in (r.error or "") or "ConnectTimeout" in (r.error or "")


def test_bad_params() -> None:
    r = check({"url": "http://x", "method": "FETCH"})
    assert r.status == "error" and "invalid params" in (r.error or "")


def test_json_subset_mismatch() -> None:
    actual = {"a": {"b": [1, 2], "c": "x"}, "d": 1}
    assert json_subset_mismatch({"a": {"c": "x"}}, actual) is None
    assert json_subset_mismatch({"a": {"b": [1, 2]}}, actual) is None
    assert json_subset_mismatch({"a": {"z": 1}}, actual) == "$.a.z: missing"
    assert json_subset_mismatch({"d": {"e": 1}}, actual) == "$.d: expected an object, got int"
