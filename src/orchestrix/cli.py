"""``orx`` command-line interface."""

from __future__ import annotations

import asyncio
import io
import logging
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlparse

import typer
from pydantic import ValidationError
from redis.exceptions import RedisError
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.logging import RichHandler
from rich.progress_bar import ProgressBar
from rich.table import Table

from orchestrix import __version__
from orchestrix.client import ControllerClient, ControllerError, ControllerUnavailableError
from orchestrix.config import Settings
from orchestrix.controller.schemas import RunHistory, RunView
from orchestrix.events import EventBus, RunCompleted, RunStarted
from orchestrix.local_runner import LocalRunner
from orchestrix.models import Suite, TaskResult, TaskSpec
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue.redis_streams import RedisStreamsQueue
from orchestrix.reporters import (
    ConsoleReporter,
    GitHubReporter,
    HtmlReporter,
    JUnitReporter,
    MarkdownReporter,
    Reporter,
    ReporterError,
)
from orchestrix.reporters.console import STATUS_STYLE, summarise_metrics, task_table
from orchestrix.worker.agent import WorkerAgent, default_worker_id
from orchestrix.worker.executor import SubprocessExecutor
from orchestrix.worker.retry import RetryPolicy

app = typer.Typer(help="Orchestrix: distributed, plugin-based automation.", no_args_is_help=True)
history_app = typer.Typer(help="Query run history (SQL storage, via the controller).")
db_app = typer.Typer(help="Manage the SQL database schema (Alembic migrations).")
app.add_typer(history_app, name="history")
app.add_typer(db_app, name="db")
console = Console()
err_console = Console(stderr=True)


def utf8_streams() -> None:
    """Make stdout/stderr UTF-8 (unencodable characters replaced, never raised).

    Windows pipes and redirected output default to the ANSI code page (cp1252), which can't
    encode Rich's spinners or status glyphs: without this, `orx run > log.txt` crashes there.
    """
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, io.TextIOWrapper):
            encoding = (stream.encoding or "").lower().replace("-", "").replace("_", "")
            if encoding != "utf8":
                stream.reconfigure(encoding="utf-8", errors="replace")


@app.callback()
def _main() -> None:
    utf8_streams()


STATE_STYLE = {
    "pending": "dim",
    "running": "cyan",
    "completed": "green",
    "failed": "red",
    "cancelled": "yellow",
}

SuiteArg = Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)]
JUnitOpt = Annotated[
    Path | None,
    typer.Option("--junit", help="Write a JUnit XML report here (for Jenkins, GitLab, ...)"),
]
HtmlOpt = Annotated[
    Path | None, typer.Option("--html", help="Write a self-contained HTML report here")
]
MarkdownOpt = Annotated[
    Path | None,
    typer.Option(
        "--markdown",
        help='Append a Markdown summary here (e.g. "$GITHUB_STEP_SUMMARY")',
    ),
]
GitHubOpt = Annotated[
    bool,
    typer.Option(
        "--github",
        help="Post a GitHub commit status (and a PR comment when on a pull request). "
        "Reads GITHUB_TOKEN, GITHUB_REPOSITORY, GITHUB_SHA, GITHUB_REF (or ORX_GITHUB_*)",
    ),
]


def _registry() -> PluginRegistry:
    return PluginRegistry.from_entry_points(extra=Settings().extra_plugins)


def _queue(settings: Settings) -> RedisStreamsQueue:
    return RedisStreamsQueue.from_url(
        settings.redis_url,
        prefix=settings.redis_prefix,
        group=settings.consumer_group,
        results_ttl_s=settings.results_ttl_s,
    )


def _retry_policy(settings: Settings) -> RetryPolicy:
    return RetryPolicy(
        base_s=settings.retry_base_s,
        max_delay_s=settings.retry_max_delay_s,
        jitter=settings.retry_jitter,
    )


def _load_suite(path: Path) -> Suite:
    try:
        return Suite.from_yaml(path)
    except (ValidationError, ValueError) as exc:
        console.print(f"[red]Invalid suite:[/red] {exc}")
        raise typer.Exit(code=1) from exc


def _check_plugins(suite: Suite, registry: PluginRegistry) -> None:
    errors = LocalRunner(registry).validate(suite)
    if errors:
        console.print("[red]Invalid suite:[/red]")
        for err in errors:
            console.print(f"  - {err}", markup=False)
        raise typer.Exit(code=1)


@app.command()
def version() -> None:
    """Print the Orchestrix version."""
    console.print(f"orchestrix {__version__}")


@app.command()
def info() -> None:
    """What this machine offers a worker: OS, CPU, Python, ONNX Runtime and its providers."""
    import platform

    from orchestrix.plugins.onnx_benchmark import short_provider_name, system_labels

    table = Table(show_header=False, box=None)
    for key, value in system_labels().items():
        table.add_row(key, value)
    try:
        import onnxruntime as ort
    except ImportError:
        table.add_row(
            "onnxruntime", "[yellow]not installed[/yellow] (pip install 'orchestrix[onnx]')"
        )
    else:
        providers = ort.get_available_providers()
        table.add_row("onnxruntime", f"{ort.__version__} ({ort.get_device()})")
        table.add_row("providers", ", ".join(f"{short_provider_name(p)} ({p})" for p in providers))
        if platform.system() == "Windows" and "DmlExecutionProvider" not in providers:
            table.add_row("", "[yellow]no DirectML: install onnxruntime-directml[/yellow]")
    table.add_row("orchestrix", __version__)
    console.print(table)


@app.command()
def plugins() -> None:
    """List installed plugins."""
    registry = _registry()
    table = Table(title="Installed plugins")
    table.add_column("name")
    table.add_column("class")
    for name in registry.names():
        cls = registry.get(name)
        table.add_row(name, f"{cls.__module__}.{cls.__qualname__}")
    console.print(table)
    for name, err in registry.load_errors.items():
        console.print(f"[red]failed to load {name}:[/red] {err}", markup=True)


@app.command()
def validate(suite_path: SuiteArg) -> None:
    """Validate a suite (structure, plugin names and plugin params) and show its tasks."""
    suite = _load_suite(suite_path)
    _check_plugins(suite, _registry())

    specs = suite.to_task_specs(run_id=uuid.uuid4().hex)
    table = Table(title=f"{suite.name} ({len(specs)} tasks, sharding={suite.sharding.value})")
    for col in ("#", "plugin", "timeout_s", "retries", "tags"):
        table.add_column(col)
    for i, spec in enumerate(specs, start=1):
        table.add_row(
            str(i), spec.plugin, str(spec.timeout_s), str(spec.max_retries), ",".join(spec.tags)
        )
    console.print(table)


@app.command()
def run(
    suite_path: SuiteArg,
    local: Annotated[
        bool, typer.Option("--local", help="Run in-process, without controller or workers")
    ] = False,
    detach: Annotated[
        bool, typer.Option("--detach", "-d", help="Print the run id and return at once")
    ] = False,
    jobs: Annotated[int, typer.Option("--jobs", "-j", min=1, help="Parallel tasks (local)")] = 1,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show output tail of non-passing tasks")
    ] = False,
    commit: Annotated[
        str | None,
        typer.Option(
            help="Code revision under test, for history and flaky detection "
            "[default: $GITHUB_SHA / $GIT_COMMIT / $CI_COMMIT_SHA, else `git rev-parse HEAD`]"
        ),
    ] = None,
    junit: JUnitOpt = None,
    html: HtmlOpt = None,
    markdown: MarkdownOpt = None,
    github: GitHubOpt = False,
) -> None:
    """Submit a suite to the controller and follow it (or --detach, or --local).

    Exits non-zero if any task failed or errored.
    """
    suite = _load_suite(suite_path)
    registry = _registry()
    _check_plugins(suite, registry)
    if detach and (junit or html or markdown or github):
        err_console.print(
            "[red]--detach returns before the run finishes, so it can't write reports.[/red] "
            "Use `orx report RUN_ID --junit ...` once it's done."
        )
        raise typer.Exit(code=2)
    commit = commit or _detect_commit()
    bus = _report_bus(
        ConsoleReporter(console, verbose=verbose), junit, html, markdown, github, commit=commit
    )

    if local:
        total = len(suite.to_task_specs("count"))
        done = 0

        def on_result(spec: TaskSpec, result: TaskResult) -> None:
            nonlocal done
            done += 1
            _print_task_line(
                done,
                total,
                spec.name or spec.plugin,
                result.status,
                result.duration_ms,
                result.worker_id,
            )

        runner = LocalRunner(
            registry,
            jobs=jobs,
            workdir=Path.cwd(),
            retry=_retry_policy(Settings()),
            on_result=on_result,
            events=bus,  # RunStarted / RunCompleted drive the reporters
        )
        with console.status(f"Running {suite.name} ({total} tasks, {jobs} job(s))..."):
            view = runner.run(suite, commit=commit).to_view()
    else:
        settings = Settings()
        with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
            accepted = client.submit(suite, commit=commit)
            for warning in accepted.warnings:
                err_console.print(f"[yellow]warning:[/yellow] {warning}", highlight=False)
            if detach:
                print(accepted.run_id)  # alone on stdout, for RUN=$(orx run -d suite.yaml)
                return
            console.print(
                f"Run [bold]{accepted.run_id}[/bold]: {accepted.total} task(s) queued "
                f"[dim](orx status {accepted.run_id} --watch)[/dim]",
                highlight=False,
            )
            bus.emit(RunStarted(accepted.run_id, suite.name, accepted.total, commit))
            view = _follow(client, accepted.run_id)
        bus.emit(RunCompleted(view))

    raise typer.Exit(code=0 if view.ok else 1)


def _report_bus(
    console_reporter: Reporter | None,
    junit: Path | None,
    html: Path | None,
    markdown: Path | None,
    github: bool,
    *,
    commit: str | None = None,
) -> EventBus:
    """An event bus with the requested reporters subscribed to RunStarted / RunCompleted.

    A reporter that fails prints a warning; it doesn't change the exit code.
    """

    def warn(event: Any, handler: Any, exc: Exception) -> None:
        err_console.print(f"[yellow]warning:[/yellow] report failed: {exc}", highlight=False)

    bus = EventBus(on_error=warn)
    reporters: list[Reporter] = [] if console_reporter is None else [console_reporter]
    if junit:
        reporters.append(JUnitReporter(junit))
    if html:
        reporters.append(HtmlReporter(html))
    if markdown:
        reporters.append(MarkdownReporter(markdown, append=True))
    if github:
        try:
            gh = GitHubReporter.from_env(sha=commit)
        except ReporterError as exc:
            err_console.print(f"[red]--github: {exc}[/red]", highlight=False)
            raise typer.Exit(code=2) from None
        bus.subscribe(RunStarted, gh.started)
        reporters.append(gh)
    for reporter in reporters:
        bus.subscribe(RunCompleted, _announcing(reporter))
    return bus


def _announcing(reporter: Reporter) -> Any:
    def handle(event: RunCompleted) -> None:
        where = reporter.report(event.run)
        if not isinstance(reporter, ConsoleReporter):
            console.print(f"[dim]{reporter.name} report: {where}[/dim]", highlight=False)

    return handle


def _detect_commit() -> str | None:
    """The revision being tested: from CI (GitHub Actions, Jenkins, GitLab) or the git checkout."""
    for var in ("GITHUB_SHA", "GIT_COMMIT", "CI_COMMIT_SHA"):
        if value := os.environ.get(var, "").strip():
            return value[:64]
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, timeout=5, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    sha = out.stdout.strip()
    return sha if out.returncode == 0 and sha else None


def _print_task_line(
    n: int, total: int, plugin: str, state: str, duration_ms: float | None, worker: str | None
) -> None:
    style = STATUS_STYLE[state]
    took = f"{duration_ms:.0f} ms" if duration_ms is not None else ""
    console.print(
        f"[dim]{n:>3}/{total}[/dim] [{style}]{state:<7}[/{style}] {plugin}"
        f" [dim]{took} on {worker or '?'}[/dim]",
        highlight=False,
    )


def _follow(client: ControllerClient, run_id: str, poll_s: float = 0.5) -> RunView:
    """Poll the run, printing each task as it settles or retries, until every task settles."""
    printed: set[str] = set()
    retries_seen: dict[str, int] = {}
    unreachable = False
    try:
        while True:
            try:
                view = client.run(run_id)
            except ControllerUnavailableError:
                if not unreachable:  # e.g. the controller is restarting; the run carries on
                    err_console.print("[yellow]controller unreachable; still trying...[/yellow]")
                unreachable = True
                time.sleep(poll_s * 4)
                continue
            unreachable = False
            for task in view.tasks:
                if task.settled and task.task_id not in printed:
                    printed.add(task.task_id)
                    _print_task_line(
                        len(printed),
                        view.status.total,
                        task.name or task.plugin,
                        task.state,
                        task.duration_ms,
                        task.worker_id,
                    )
                elif task.state == "retrying" and retries_seen.get(task.task_id, 0) < task.attempts:
                    retries_seen[task.task_id] = task.attempts
                    console.print(
                        f"    [yellow]retry[/yellow]   {task.name or task.plugin} [dim]attempt"
                        f" {task.attempts} {task.last_status} on {task.worker_id}:"
                        f" {task.error or ''}[/dim]",
                        highlight=False,
                    )
            if view.status.done >= view.status.total:
                return view
            time.sleep(poll_s)
    except KeyboardInterrupt:
        err_console.print(
            f"\n[yellow]Stopped following; the run continues.[/yellow] "
            f"orx status {run_id} --watch | orx cancel {run_id}",
            highlight=False,
        )
        raise typer.Exit(code=130) from None


@contextmanager
def _controller_errors(settings: Settings) -> Iterator[None]:
    """Turn client errors into a message and an exit code (2: unreachable, 1: refused)."""
    try:
        yield
    except ControllerUnavailableError as exc:
        err_console.print(
            f"[red]Cannot reach the controller at {settings.controller_url}[/red] "
            f"(start one with `orx controller`, or set ORX_CONTROLLER_URL): {exc}",
            highlight=False,
        )
        raise typer.Exit(code=2) from exc
    except ControllerError as exc:
        err_console.print(f"[red]Controller refused ({exc.status_code}):[/red]")
        for line in _detail_lines(exc.detail):
            err_console.print(f"  - {line}", markup=False, highlight=False)
        raise typer.Exit(code=1) from exc


def _detail_lines(detail: Any) -> list[str]:
    if not isinstance(detail, list):
        return [str(detail)]
    lines = []
    for item in detail:
        if isinstance(item, dict) and "msg" in item:  # FastAPI validation error
            loc = ".".join(str(p) for p in item.get("loc", []))
            lines.append(f"{loc}: {item['msg']}")
        else:
            lines.append(str(item))
    return lines


@app.command()
def status(
    run_id: Annotated[str | None, typer.Argument(help="Run id (omit to list recent runs)")] = None,
    watch: Annotated[
        bool, typer.Option("--watch", "-w", help="Refresh live until the run finishes")
    ] = False,
    interval: Annotated[float, typer.Option(min=0.1, help="Refresh interval (s)")] = 1.0,
    limit: Annotated[int, typer.Option(min=1, help="Runs to list")] = 20,
) -> None:
    """Show a run's progress (live with --watch), or list recent runs."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        if run_id is None:
            _print_runs(client, limit)
            return
        view = client.run(run_id)
        if watch and view.status.done < view.status.total:
            with Live(_render_status(view), console=console, auto_refresh=False) as live:
                try:
                    while view.status.done < view.status.total:
                        time.sleep(interval)
                        try:
                            view = client.run(run_id)
                        except ControllerUnavailableError:
                            continue  # keep the last view up while the controller restarts
                        live.update(_render_status(view), refresh=True)
                except KeyboardInterrupt:
                    raise typer.Exit(code=130) from None
        else:
            console.print(_render_status(view))
    finished = view.status.done >= view.status.total
    raise typer.Exit(code=1 if finished and not view.ok else 0)


def _print_runs(client: ControllerClient, limit: int) -> None:
    runs = client.runs(limit)
    if not runs:
        console.print("[yellow]No runs yet.[/yellow]")
        return
    table = Table(title="Recent runs")
    table.add_column("run id", no_wrap=True)
    for col in ("suite", "state", "progress", "created"):
        table.add_column(col)
    for r in runs:
        style = STATE_STYLE[r.state]
        table.add_row(
            r.run_id,
            r.suite_name,
            f"[{style}]{r.state}[/{style}]",
            f"{r.done}/{r.total}",
            r.created_at.astimezone().strftime("%Y-%m-%d %H:%M:%S"),
        )
    console.print(table)


def _render_status(view: RunView) -> RenderableType:
    s = view.status
    style = STATE_STYLE[s.state]
    end = s.finished_at or datetime.now(UTC)
    elapsed = (end - s.created_at).total_seconds()
    retrying = sum(t.state == "retrying" for t in view.tasks)
    header = (
        f"[bold]{view.suite_name}[/bold]  run {view.run_id}  [{style}]{s.state}[/{style}]"
        f"  [dim]{elapsed:,.1f}s, sharding={view.sharding.value}"
        + (f", commit {view.commit[:10]}" if view.commit else "")
        + "[/dim]"
    )
    bar = Table.grid(padding=(0, 1))
    bar.add_row(ProgressBar(total=s.total, completed=s.done, width=40), f"{s.done}/{s.total}")
    counts = (
        f"[green]{s.passed} passed[/green]  [red]{s.failed} failed[/red]  "
        f"[bold red]{s.errored} errored[/bold red]  [yellow]{s.skipped} skipped[/yellow]  "
        f"[yellow]{retrying} retrying[/yellow]  [dim]{s.total - s.done - retrying} queued[/dim]"
    )
    # Small runs: every task. Big ones: only what needs attention.
    interesting = [
        t for t in view.tasks if len(view.tasks) <= 25 or t.state not in ("passed", "queued")
    ]
    parts: list[RenderableType] = [header, bar, counts]
    if interesting:
        parts.append(task_table(interesting, numbered=False))
    return Group(*parts)


@app.command()
def report(
    run_id: str,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show output tail of non-passing tasks")
    ] = False,
    junit: JUnitOpt = None,
    html: HtmlOpt = None,
    markdown: MarkdownOpt = None,
    github: GitHubOpt = False,
) -> None:
    """Print a run's result table (and write reports). Exits non-zero if any task failed."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        view = client.run(run_id)
    if view.status.done < view.status.total:
        console.print(
            f"[yellow]Run still in progress ({view.status.done}/{view.status.total}).[/yellow]"
        )
    bus = _report_bus(
        ConsoleReporter(console, verbose=verbose), junit, html, markdown, github, commit=view.commit
    )
    bus.emit(RunCompleted(view))
    raise typer.Exit(code=0 if view.ok else 1)


@app.command()
def cancel(run_id: str) -> None:
    """Cancel a run: workers skip its tasks that haven't started."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        view = client.cancel(run_id)
    console.print(
        f"Run {run_id} cancelled; {view.status.total - view.status.done} task(s) will be skipped."
    )


@app.command()
def controller(
    host: Annotated[
        str | None, typer.Option(help="Bind address (default: from ORX_CONTROLLER_URL)")
    ] = None,
    port: Annotated[
        int | None, typer.Option(help="Port (default: from ORX_CONTROLLER_URL)")
    ] = None,
    access_log: Annotated[bool, typer.Option(help="Log every HTTP request")] = False,
) -> None:
    """Start the controller API (FastAPI on uvicorn)."""
    import uvicorn

    from orchestrix.controller.api import create_app

    settings = Settings()
    url = urlparse(settings.controller_url)
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[RichHandler(console=console, show_path=False)],
    )
    uvicorn.run(
        create_app(settings),
        host=host or url.hostname or "127.0.0.1",
        port=port or url.port or 8000,
        log_config=None,  # keep our Rich handler
        access_log=access_log,  # `orx status --watch` polls; don't log each poll by default
    )


@app.command()
def worker(
    worker_id: Annotated[
        str | None, typer.Option("--id", help="Worker id (default: <hostname>-<pid>)")
    ] = None,
    tags: Annotated[
        list[str] | None,
        typer.Option("--tag", "-t", help="Also consume orx:tasks:<tag> (repeatable)"),
    ] = None,
    concurrency: Annotated[
        int | None, typer.Option("--concurrency", "-c", min=1, help="Tasks run at once")
    ] = None,
    auto_tags: Annotated[
        bool,
        typer.Option(
            "--auto-tags",
            help="Also tag by OS (windows/linux/macos) and ONNX Runtime accelerator "
            "(directml, cuda, coreml, ...)",
        ),
    ] = False,
) -> None:
    """Start a worker that pulls tasks from Redis until Ctrl+C / SIGTERM."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[RichHandler(console=console, show_path=False)],
    )
    settings = Settings()
    all_tags = list(tags or [])
    if auto_tags:
        from orchestrix.worker.capabilities import capability_tags

        all_tags += [t for t in capability_tags() if t not in all_tags]
    asyncio.run(
        _run_worker(
            settings,
            worker_id or default_worker_id(),
            all_tags,
            concurrency or settings.worker_concurrency,
        )
    )


async def _run_worker(
    settings: Settings, worker_id: str, tags: list[str], concurrency: int
) -> None:
    queue = _queue(settings)

    def on_result(spec: TaskSpec, result: TaskResult) -> None:
        style = STATUS_STYLE[result.status]
        retry = "" if result.final else " (will retry)"
        console.print(
            f"[{style}]{result.status:<7}[/{style}] {spec.plugin} {spec.task_id[:8]}"
            f" [dim]attempt {spec.attempt + 1}, {result.duration_ms:.0f} ms{retry}[/dim]"
        )

    agent = WorkerAgent(
        queue,
        SubprocessExecutor(kill_grace_s=settings.kill_grace_s),
        worker_id=worker_id,
        tags=tags,
        concurrency=concurrency,
        block_ms=settings.block_ms,
        retry=_retry_policy(settings),
        heartbeat_interval_s=settings.heartbeat_interval_s,
        heartbeat_ttl_s=settings.heartbeat_ttl_s,
        reclaim_grace_s=settings.reclaim_grace_s,
        reclaim_interval_s=settings.reclaim_interval_s,
        retry_poll_s=settings.retry_poll_s,
        max_deliveries=settings.max_deliveries,
        shutdown_timeout_s=settings.shutdown_timeout_s,
        on_start=lambda spec: console.print(f"[dim]start   {spec.plugin} {spec.task_id[:8]}[/dim]"),
        on_result=on_result,
    )
    _install_stop_handlers(agent)
    try:
        await agent.run()
    except RedisError as exc:
        console.print(f"[red]Cannot reach Redis at {settings.redis_url}:[/red] {exc}")
        raise typer.Exit(code=2) from exc
    finally:
        await queue.close()


@app.command()
def workers() -> None:
    """List workers with a live heartbeat (asks the controller)."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        ids = client.workers()
    if not ids:
        console.print("[yellow]No live workers.[/yellow]")
        return
    for wid in ids:
        console.print(wid, markup=False, highlight=False)


# --------------------------------------------------------------------------- stored results


def _when(dt: datetime | None) -> str:
    return dt.astimezone().strftime("%Y-%m-%d %H:%M:%S") if dt else ""


def _ms(value: float | None) -> str:
    return f"{value:,.1f}" if value is not None else ""


@app.command()
def attempts(
    run_id: str,
    task: Annotated[str | None, typer.Option("--task", "-t", help="Only this task id")] = None,
) -> None:
    """Every attempt of a run's tasks, including retried ones (from Mongo)."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        rows = client.attempts(run_id, task_id=task)
    if not rows:
        console.print(f"[yellow]No stored attempts for run {run_id}.[/yellow]")
        raise typer.Exit(code=1)
    table = Table(title=f"Attempts of run {run_id[:12]}")
    for col in ("task", "attempt", "status", "final", "duration", "worker", "details"):
        table.add_column(col, overflow="fold")
    for a in rows:
        style = STATUS_STYLE[a.status]
        labels = " ".join(f"{k}={v}" for k, v in sorted(a.labels.items()))
        table.add_row(
            a.name or a.plugin,
            str(a.attempt),
            f"[{style}]{a.status}[/{style}]",
            "yes" if a.final else "[dim]retried[/dim]",
            f"{a.duration_ms:,.0f} ms",
            a.worker_id,
            a.error or labels or summarise_metrics(a.metrics),
        )
    console.print(table)


@app.command()
def logs(
    run_id: str,
    task: Annotated[str, typer.Argument(help="Task id or task name")],
    attempt: Annotated[
        int | None, typer.Option("--attempt", "-a", min=0, help="Default: the last one")
    ] = None,
) -> None:
    """Print the output a task attempt captured (from Mongo)."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        text = client.log(run_id, task, attempt=attempt)
    sys.stdout.write(text if text.endswith("\n") or not text else text + "\n")


@history_app.command("runs")
def history_runs(
    suite: Annotated[str | None, typer.Option("--suite", "-s")] = None,
    limit: Annotated[int, typer.Option("--limit", "-n", min=1, max=500)] = 20,
) -> None:
    """Stored runs, newest first."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        rows = client.history_runs(suite=suite, limit=limit)
    _print_history_runs(rows)


def _print_history_runs(rows: list[RunHistory]) -> None:
    if not rows:
        console.print("[yellow]No stored runs.[/yellow]")
        return
    table = Table(title="Run history")
    table.add_column("run id", no_wrap=True)
    table.add_column("suite", no_wrap=True)
    for col in ("state", "passed", "failed", "errored", "skipped", "commit"):
        table.add_column(col)
    table.add_column("created", no_wrap=True)
    for r in rows:
        style = STATE_STYLE[r.state]
        table.add_row(
            r.run_id,
            r.suite,
            f"[{style}]{r.state}[/{style}]",
            f"{r.passed}/{r.total}",
            str(r.failed),
            str(r.errored),
            str(r.skipped),
            (r.commit or "")[:10],
            _when(r.created_at),
        )
    console.print(table)


@history_app.command("task")
def history_task(
    suite: str,
    name: Annotated[str, typer.Argument(help="Task name, e.g. shell-1 or shell-1[2]")],
    limit: Annotated[int, typer.Option("--limit", "-n", min=1, max=500)] = 20,
) -> None:
    """One task's results across runs, newest first."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        rows = client.history_tasks(suite, name, limit=limit)
    if not rows:
        console.print(f"[yellow]No stored results for {name} in suite {suite}.[/yellow]")
        return
    table = Table(title=f"{suite} / {name}")
    for col in ("run", "status", "attempts", "duration", "worker", "commit", "when", "error"):
        table.add_column(col, overflow="fold")
    for t in rows:
        style = STATUS_STYLE[t.status]
        table.add_row(
            t.run_id[:12],
            f"[{style}]{t.status}[/{style}]",
            str(t.attempts),
            f"{t.duration_ms:,.0f} ms" if t.duration_ms is not None else "",
            t.worker_id or "",
            (t.commit or "")[:10],
            _when(t.run_created_at),
            t.error or "",
        )
    console.print(table)


@history_app.command("flaky")
def history_flaky(
    suite: Annotated[str | None, typer.Option("--suite", "-s")] = None,
    window: Annotated[
        int, typer.Option("--window", "-w", min=2, max=500, help="Look at each suite's last N runs")
    ] = 20,
) -> None:
    """Tasks that both passed and failed recently, or passed only on a retry."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        rows = client.flaky(suite=suite, window=window)
    if not rows:
        console.print(f"[green]No flaky tasks in the last {window} runs.[/green]")
        return
    table = Table(title=f"Flaky tasks (last {window} runs per suite)")
    for col in ("suite", "task", "runs", "passed", "not passed", "passed on retry", "flips"):
        table.add_column(col)
    table.add_column("same commit, both outcomes", overflow="fold")
    for f in rows:
        table.add_row(
            f.suite,
            f.name,
            str(f.runs),
            str(f.passed),
            str(f.not_passed),
            str(f.passed_on_retry),
            str(f.flips),
            ", ".join(c[:10] for c in f.mixed_commits),
        )
    console.print(table)


@history_app.command("bench")
def history_bench(
    model: str,
    provider: Annotated[str | None, typer.Option("--provider", "-p")] = None,
    batch_size: Annotated[int | None, typer.Option("--batch-size", "-b", min=1)] = None,
    limit: Annotated[int, typer.Option("--limit", "-n", min=1, max=1000)] = 30,
) -> None:
    """Latency trend of a model, oldest to newest (e.g. squeezenet on DirectML)."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        points = client.benchmarks(model, provider=provider, batch_size=batch_size, limit=limit)
    if not points:
        console.print(f"[yellow]No benchmarks stored for {model}.[/yellow]")
        return
    table = Table(title=f"{model} latency (last {len(points)})")
    for col in ("when", "provider", "batch", "p50 ms", "p95 ms", "p99 ms", "img/s", "commit"):
        table.add_column(col)
    for b in reversed(points):
        table.add_row(
            _when(b.created_at),
            b.provider,
            str(b.batch_size),
            _ms(b.p50_ms),
            _ms(b.p95_ms),
            _ms(b.p99_ms),
            _ms(b.throughput_ips),
            (b.commit or "")[:10],
        )
    console.print(table)


def _sql_url(url: str | None) -> str:
    resolved = url or Settings().sql_url
    if not resolved:
        err_console.print("[red]No database: set ORX_SQL_URL or pass --url.[/red]")
        raise typer.Exit(code=2)
    return resolved


UrlOpt = Annotated[str | None, typer.Option("--url", help="Database URL [default: $ORX_SQL_URL]")]


@db_app.command("upgrade")
def db_upgrade(revision: str = "head", url: UrlOpt = None) -> None:
    """Apply migrations up to REVISION (the controller also does this at start-up)."""
    from orchestrix.storage.migrate import current, upgrade

    target = _sql_url(url)
    upgrade(target, revision)
    console.print(f"Database at revision [bold]{asyncio.run(current(target))}[/bold].")


@db_app.command("downgrade")
def db_downgrade(revision: str, url: UrlOpt = None) -> None:
    """Revert migrations down to REVISION (``base`` drops every table)."""
    from orchestrix.storage.migrate import current, downgrade

    target = _sql_url(url)
    downgrade(target, revision)
    console.print(f"Database at revision [bold]{asyncio.run(current(target))}[/bold].")


@db_app.command("current")
def db_current(url: UrlOpt = None) -> None:
    """Show the database's revision and the latest one available."""
    from orchestrix.storage.migrate import current, head

    rev = asyncio.run(current(_sql_url(url)))
    latest = head()
    state = "[green]up to date[/green]" if rev == latest else "[yellow]needs upgrade[/yellow]"
    console.print(f"Database at {rev or 'nothing (empty)'}; latest is {latest}: {state}")


def _install_stop_handlers(agent: WorkerAgent) -> None:
    """First Ctrl+C/SIGTERM: finish in-flight tasks, then exit. Second: exit immediately."""
    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        if agent.stopping:
            raise KeyboardInterrupt
        console.print("[yellow]Stopping after in-flight tasks (again to force)...[/yellow]")
        agent.stop()

    if sys.platform == "win32":  # no add_signal_handler on the Proactor loop
        signal.signal(signal.SIGINT, lambda _s, _f: loop.call_soon_threadsafe(request_stop))
        signal.signal(signal.SIGTERM, lambda _s, _f: loop.call_soon_threadsafe(request_stop))
    else:
        loop.add_signal_handler(signal.SIGINT, request_stop)
        loop.add_signal_handler(signal.SIGTERM, request_stop)


if __name__ == "__main__":
    app()
