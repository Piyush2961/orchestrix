"""JUnit, HTML, Markdown, console and GitHub reporters."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from rich.console import Console

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.events import EventBus, RunCompleted, RunStarted
from orchestrix.models import RunStatus, ShardingStrategy
from orchestrix.reporters import (
    ConsoleReporter,
    GitHubReporter,
    HtmlReporter,
    JUnitReporter,
    MarkdownReporter,
    ReporterError,
    html,
    junit,
    markdown,
)

SHA = "0123456789abcdef0123456789abcdef01234567"
T0 = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)


def make_run(*, pending: bool = False, commit: str | None = SHA) -> RunView:
    tasks = [
        TaskView(
            task_id="a" * 32,
            plugin="shell",
            name="lint",
            state="passed",
            attempts=1,
            worker_id="w1",
            duration_ms=1200,
            tags=["fast"],
        ),
        TaskView(
            task_id="b" * 32,
            plugin="pytest",
            name="unit <core>",
            state="failed",
            attempts=1,
            worker_id="w2",
            duration_ms=3400,
            error="2 of 10 tests failed\ntest_a, test_b",
            metrics={"tests": 10, "passed": 8},
            stdout_tail="FAILED test_a\x1b[31m\x00 oops & <stuff>",
        ),
        TaskView(
            task_id="c" * 32,
            plugin="shell",
            name="hang",
            state="timeout",
            attempts=3,
            worker_id="w1",
            duration_ms=5000,
            error="timed out after 5s",
        ),
        TaskView(
            task_id="d" * 32,
            plugin="onnx_benchmark",
            name="bench",
            state="passed",
            attempts=2,
            duration_ms=900.5,
            metrics={"p50_ms": 3.25, "p95_ms": 4.5},
            labels={"provider": "CPUExecutionProvider"},
        ),
        TaskView(task_id="e" * 32, plugin="shell", name="skip-me", state="skipped", attempts=1),
    ]
    if pending:
        tasks.append(TaskView(task_id="f" * 32, plugin="shell", name="later", state="queued"))
    status = RunStatus(
        run_id="9" * 32,
        state="running" if pending else "failed",
        total=len(tasks),
        passed=2,
        failed=1,
        errored=1,
        skipped=1,
        created_at=T0,
        finished_at=None if pending else T0 + timedelta(seconds=12.5),
    )
    return RunView(
        suite_name="smoke.ci",
        sharding=ShardingStrategy.BY_TASK,
        status=status,
        tasks=tasks,
        commit=commit,
    )


# -- JUnit ---------------------------------------------------------------------------------


def test_junit_structure() -> None:
    root = ET.fromstring(junit.render(make_run()))
    assert root.tag == "testsuites"
    (suite,) = root
    assert suite.get("name") == "smoke.ci"
    assert {k: suite.get(k) for k in ("tests", "failures", "errors", "skipped", "time")} == {
        "tests": "5",
        "failures": "1",
        "errors": "1",
        "skipped": "1",
        "time": "12.500",
    }
    assert suite.get("timestamp") == "2026-12-11T09:30:00"
    props = {p.get("name"): p.get("value") for p in suite.iter("property")}
    assert props["commit"] == SHA and props["state"] == "failed"

    cases = {c.get("name"): c for c in suite.iter("testcase")}
    assert list(cases) == ["lint", "unit <core>", "hang", "bench", "skip-me"]
    assert cases["lint"].get("classname") == "smoke_ci.shell"  # dots would split the package
    assert cases["lint"].get("time") == "1.200"
    assert list(cases["lint"]) == [cases["lint"].find("system-out")]

    failure = cases["unit <core>"].find("failure")
    assert failure is not None
    assert failure.get("message") == "2 of 10 tests failed"
    assert failure.text == "2 of 10 tests failed\ntest_a, test_b"
    error = cases["hang"].find("error")
    assert error is not None and error.get("type") == "timeout"
    assert cases["skip-me"].find("skipped") is not None

    out = cases["bench"].findtext("system-out") or ""
    assert "attempts: 2" in out and "metric p95_ms: 4.50" in out
    assert "label provider: CPUExecutionProvider" in out


def test_junit_strips_characters_xml_cannot_hold() -> None:
    text = junit.render(make_run())
    root = ET.fromstring(text)  # would raise on \x00 / \x1b
    out = next(c for c in root.iter("testcase") if c.get("name") == "unit <core>")
    assert "oops & <stuff>" in (out.findtext("system-out") or "")
    assert "\x00" not in text and "\x1b" not in text and "[31m" not in text


def test_junit_marks_unfinished_tasks_skipped() -> None:
    root = ET.fromstring(junit.render(make_run(pending=True)))
    later = next(c for c in root.iter("testcase") if c.get("name") == "later")
    skipped = later.find("skipped")
    assert skipped is not None and "not finished" in (skipped.get("message") or "")
    assert root[0].get("skipped") == "2"


def test_junit_reporter_writes_file(tmp_path: Path) -> None:
    path = tmp_path / "reports" / "nested" / "junit.xml"
    where = JUnitReporter(path).report(make_run())
    assert where == str(path)
    assert path.read_text(encoding="utf-8").startswith('<?xml version="1.0" encoding="UTF-8"?>')


def test_file_reporter_error_is_a_reporter_error(tmp_path: Path) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("x")
    with pytest.raises(ReporterError, match="cannot write"):
        JUnitReporter(blocker / "junit.xml").report(make_run())


# -- HTML ----------------------------------------------------------------------------------


def test_html_report_content_and_escaping() -> None:
    page = html.render(make_run(), generated_at=T0)
    assert page.startswith("<!DOCTYPE html>")
    assert "<title>smoke.ci: 2 passed, 1 failed, 1 errored, 1 skipped of 5</title>" in page
    assert "unit &lt;core&gt;" in page and "unit <core>" not in page  # autoescaped
    assert "FAILED test_a oops &amp; &lt;stuff&gt;" in page  # colour codes stripped
    assert "commit <code>0123456789ab</code>" in page
    assert "12.5 s" in page
    assert "p95_ms <b>4.50</b>" in page and "provider <b>CPUExecutionProvider</b>" in page
    assert "3 attempts" in page
    assert "passed on retry" in page  # bench passed on its 2nd attempt
    # Problems first: the failed/timed-out rows come before the passed ones.
    assert page.index("unit &lt;core&gt;") < page.index(">lint<")
    assert "http" not in page.split("<body>")[1]  # self-contained: no external assets


def test_html_report_of_a_run_in_progress() -> None:
    page = html.render(make_run(pending=True))
    assert 'class="verdict running"' in page and "not finished" in page


def test_html_reporter_writes_file(tmp_path: Path) -> None:
    path = tmp_path / "report.html"
    HtmlReporter(path).report(make_run())
    assert "smoke.ci" in path.read_text(encoding="utf-8")


# -- Markdown ------------------------------------------------------------------------------


def test_markdown_summary() -> None:
    text = markdown.render(make_run(), link="https://ci/1")
    lines = text.splitlines()
    assert lines[0] == "### ❌ Orchestrix: smoke.ci"
    assert "**2 passed, 1 failed, 1 errored, 1 skipped of 5**" in lines[2]
    assert "commit `0123456789ab`" in lines[2]
    assert "[Full report](https://ci/1)" in text
    rows = [line for line in lines if line.startswith("| ") and "---" not in line][1:]
    assert [r.split("|")[2].strip() for r in rows] == [
        "unit &lt;core>",
        "hang",
        "lint",
        "bench",
        "skip-me",
    ]  # problems first
    assert "3 attempts. timed out after 5s" in text
    assert "2 of 10 tests failed test_a, test_b" in text  # newlines don't break the table


def test_markdown_escapes_pipes_and_caps_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    run = make_run()
    run.tasks[0].name = "a|b"
    monkeypatch.setattr(markdown, "MAX_ROWS", 2)
    text = markdown.render(run)
    assert "a\\|b" not in text  # capped out: problems listed first
    assert "_…and 3 more task(s)._" in text
    monkeypatch.setattr(markdown, "MAX_ROWS", 50)
    assert "a\\|b" in markdown.render(run)


def test_markdown_reporter_appends(tmp_path: Path) -> None:
    path = tmp_path / "summary.md"
    path.write_text("# Job\n", encoding="utf-8")
    MarkdownReporter(path, append=True).report(make_run())
    text = path.read_text(encoding="utf-8")
    assert text.startswith("# Job\n### ❌ Orchestrix")


def test_all_passed_markdown_is_green() -> None:
    run = make_run()
    run.tasks = [t for t in run.tasks if t.state == "passed"]
    run.status = RunStatus(run_id="1", state="completed", total=2, passed=2, created_at=T0)
    assert markdown.render(run).startswith("### ✅")


# -- console -------------------------------------------------------------------------------


def test_console_reporter() -> None:
    con = Console(record=True, width=200)
    ConsoleReporter(con, verbose=True).report(make_run())
    out = con.export_text()
    assert "5 tasks: 2 passed, 1 failed, 1 errored, 1 skipped" in out
    assert "8/10 tests passed" not in out  # the error message wins over metrics
    assert "p50_ms 3.25, p95_ms 4.50" in out
    assert "FAILED test_a" in out  # verbose: output of non-passing tasks


# -- reporters on the event bus ------------------------------------------------------------


def test_reporters_attach_to_run_completed(tmp_path: Path) -> None:
    bus = EventBus()
    JUnitReporter(tmp_path / "j.xml").attach(bus)
    detach = HtmlReporter(tmp_path / "r.html").attach(bus)
    detach()
    bus.emit(RunCompleted(make_run()))
    assert (tmp_path / "j.xml").exists() and not (tmp_path / "r.html").exists()


# -- GitHub --------------------------------------------------------------------------------


class FakeGitHub:
    """Records requests; serves a PR's comments (two pages) and accepts writes."""

    def __init__(self, existing: list[dict[str, Any]] | None = None, fail: int = 0) -> None:
        self.requests: list[httpx.Request] = []
        self.comments = existing or []
        self.fail = fail

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail:
            return httpx.Response(self.fail, json={"message": "Bad credentials"})
        path = request.url.path
        if request.method == "GET" and path.endswith("/comments"):
            page = int(request.url.params.get("page", "1"))
            headers = {}
            if page == 1:
                nxt = request.url.copy_merge_params({"page": "2"})
                headers["link"] = f'<{nxt}>; rel="next"'
                return httpx.Response(200, json=[{"id": 1, "body": "unrelated"}], headers=headers)
            return httpx.Response(200, json=self.comments)
        return httpx.Response(201, json={"html_url": f"https://github.com{path}#new"})

    def bodies(self) -> list[tuple[str, str, dict[str, Any]]]:
        return [
            (r.method, r.url.path, json.loads(r.content) if r.content else {})
            for r in self.requests
        ]


def gh(fake: FakeGitHub, **kwargs: Any) -> GitHubReporter:
    return GitHubReporter(
        "tok",
        "octo/repo",
        client=httpx.Client(transport=httpx.MockTransport(fake)),
        api_url="https://api.example",
        **kwargs,
    )


def test_github_pending_then_final_status() -> None:
    fake = FakeGitHub()
    reporter = gh(fake, target_url="https://ctl/runs/{run_id}/report.html")
    bus = EventBus()
    reporter.attach(bus)
    run = make_run()
    bus.emit(RunStarted(run.run_id, run.suite_name, 5, SHA))
    bus.emit(RunCompleted(run))

    (m1, p1, b1), (m2, p2, b2) = fake.bodies()
    assert (m1, p1) == (m2, p2) == ("POST", f"/repos/octo/repo/statuses/{SHA}")
    assert b1["state"] == "pending" and b1["context"] == "orchestrix/smoke.ci"
    assert b2 == {
        "state": "failure",
        "description": "2 passed, 1 failed, 1 errored, 1 skipped of 5",
        "context": "orchestrix/smoke.ci",
        "target_url": f"https://ctl/runs/{run.run_id}/report.html",
    }
    req = fake.requests[0]
    assert req.headers["authorization"] == "Bearer tok"
    assert str(req.url).startswith("https://api.example/repos/")


def test_github_success_and_cancelled_states() -> None:
    fake = FakeGitHub()
    reporter = gh(fake)
    run = make_run()
    run.tasks = run.tasks[:1]
    run.status = RunStatus(run_id="1", state="completed", total=1, passed=1)
    reporter.report(run)
    run.status.state = "cancelled"
    reporter.report(run)
    assert [b["state"] for _, _, b in fake.bodies()] == ["success", "error"]


def test_github_ignores_a_short_commit_but_uses_the_fallback_sha() -> None:
    fake = FakeGitHub()
    gh(fake, sha=SHA.upper()).report(make_run(commit="demo0001"))
    assert fake.bodies()[0][1] == f"/repos/octo/repo/statuses/{SHA}"

    with pytest.raises(ReporterError, match="no full commit SHA"):
        gh(FakeGitHub()).report(make_run(commit="demo0001"))


def test_github_pr_comment_created_then_updated() -> None:
    fake = FakeGitHub()
    url = gh(fake, pr=7).comment(make_run())
    assert url.endswith("#new")
    get1, get2, post = fake.bodies()
    assert get1[:2] == get2[:2] == ("GET", "/repos/octo/repo/issues/7/comments")
    assert post[:2] == ("POST", "/repos/octo/repo/issues/7/comments")
    body = post[2]["body"]
    assert body.startswith("<!-- orchestrix:smoke.ci -->\n### ❌ Orchestrix: smoke.ci")

    fake = FakeGitHub(existing=[{"id": 42, "body": "<!-- orchestrix:smoke.ci -->\nold"}])
    gh(fake, pr=7).report(make_run())
    methods = [(m, p) for m, p, _ in fake.bodies()]
    assert ("PATCH", "/repos/octo/repo/issues/comments/42") in methods
    assert ("POST", f"/repos/octo/repo/statuses/{SHA}") in methods


def test_github_api_errors_become_reporter_errors() -> None:
    with pytest.raises(ReporterError, match="401 Bad credentials"):
        gh(FakeGitHub(fail=401)).report(make_run())


def test_github_config_validation() -> None:
    with pytest.raises(ReporterError, match="token"):
        GitHubReporter("", "octo/repo")
    with pytest.raises(ReporterError, match="owner/name"):
        GitHubReporter("t", "not a repo")


def test_github_from_actions_environment() -> None:
    env = {
        "GITHUB_TOKEN": "ghs_x",
        "GITHUB_REPOSITORY": "octo/repo",
        "GITHUB_SHA": SHA,
        "GITHUB_REF": "refs/pull/12/merge",
        "GITHUB_SERVER_URL": "https://github.com",
        "GITHUB_RUN_ID": "99",
    }
    r = GitHubReporter.from_env(env)
    assert (r.repo, r.sha, r.pr) == ("octo/repo", SHA, 12)
    assert r.target_url == "https://github.com/octo/repo/actions/runs/99"
    r.close()

    jenkins = GitHubReporter.from_env(
        {
            "ORX_GITHUB_TOKEN": "t",
            "ORX_GITHUB_REPO": "me/x",
            "GITHUB_REF": "refs/heads/main",
            "BUILD_URL": "https://jenkins/job/1/",
        },
        sha="override",
    )
    assert (jenkins.repo, jenkins.pr, jenkins.sha) == ("me/x", None, "override")
    assert jenkins.target_url == "https://jenkins/job/1/"
    jenkins.close()
