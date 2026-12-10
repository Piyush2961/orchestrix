"""``orx`` command-line interface."""

from __future__ import annotations

import asyncio
import logging
import signal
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
from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.local_runner import LocalRunner
from orchestrix.models import Suite, TaskResult, TaskSpec
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue.redis_streams import RedisStreamsQueue
from orchestrix.worker.agent import WorkerAgent, default_worker_id
from orchestrix.worker.executor import SubprocessExecutor
from orchestrix.worker.retry import RetryPolicy

app = typer.Typer(help="Orchestrix: distributed, plugin-based automation.", no_args_is_help=True)
console = Console()
err_console = Console(stderr=True)

STATUS_STYLE = {
    "passed": "green",
    "failed": "red",
    "error": "bold red",
    "timeout": "magenta",
    "skipped": "yellow",
    "queued": "dim",
    "retrying": "yellow",
}
STATE_STYLE = {
    "pending": "dim",
    "running": "cyan",
    "completed": "green",
    "failed": "red",
    "cancelled": "yellow",
}

SuiteArg = Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)]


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
) -> None:
    """Submit a suite to the controller and follow it (or --detach, or --local).

    Exits non-zero if any task failed or errored.
    """
    suite = _load_suite(suite_path)
    registry = _registry()
    _check_plugins(suite, registry)

    if local:
        total = len(suite.to_task_specs("count"))
        done = 0

        def on_result(spec: TaskSpec, result: TaskResult) -> None:
            nonlocal done
            done += 1
            _print_task_line(
                done, total, spec.plugin, result.status, result.duration_ms, result.worker_id
            )

        runner = LocalRunner(
            registry,
            jobs=jobs,
            workdir=Path.cwd(),
            retry=_retry_policy(Settings()),
            on_result=on_result,
        )
        with console.status(f"Running {suite.name} ({total} tasks, {jobs} job(s))..."):
            view = runner.run(suite).to_view()
    else:
        settings = Settings()
        with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
            accepted = client.submit(suite)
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
            view = _follow(client, accepted.run_id)

    _print_report(view, verbose=verbose)
    raise typer.Exit(code=0 if view.ok else 1)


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
                        task.plugin,
                        task.state,
                        task.duration_ms,
                        task.worker_id,
                    )
                elif task.state == "retrying" and retries_seen.get(task.task_id, 0) < task.attempts:
                    retries_seen[task.task_id] = task.attempts
                    console.print(
                        f"    [yellow]retry[/yellow]   {task.plugin} [dim]attempt {task.attempts}"
                        f" {task.last_status} on {task.worker_id}: {task.error or ''}[/dim]",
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
        f"  [dim]{elapsed:,.1f}s, sharding={view.sharding.value}[/dim]"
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
        parts.append(_task_table(interesting, numbered=False))
    return Group(*parts)


def _task_table(tasks: list[TaskView], *, numbered: bool = True, title: str | None = None) -> Table:
    table = Table(title=title)
    columns = ["plugin", "status", "attempts", "duration", "worker", "details"]
    for col in ["#", *columns] if numbered else columns:
        table.add_column(col, overflow="fold")
    for i, t in enumerate(tasks, start=1):
        style = STATUS_STYLE[t.state]
        row = [
            t.plugin,
            f"[{style}]{t.state}[/{style}]",
            str(t.attempts),
            f"{t.duration_ms:,.0f} ms" if t.duration_ms is not None else "",
            t.worker_id or "",
            t.error or _summarise_metrics(t.metrics),
        ]
        table.add_row(*([str(i), *row] if numbered else row))
    return table


@app.command()
def report(
    run_id: str,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show output tail of non-passing tasks")
    ] = False,
) -> None:
    """Print a run's result table. Exits non-zero if any task failed or errored."""
    settings = Settings()
    with ControllerClient(settings.controller_url) as client, _controller_errors(settings):
        view = client.run(run_id)
    if view.status.done < view.status.total:
        console.print(
            f"[yellow]Run still in progress ({view.status.done}/{view.status.total}).[/yellow]"
        )
    _print_report(view, verbose=verbose)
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
) -> None:
    """Start a worker that pulls tasks from Redis until Ctrl+C / SIGTERM."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[RichHandler(console=console, show_path=False)],
    )
    settings = Settings()
    asyncio.run(
        _run_worker(
            settings,
            worker_id or default_worker_id(),
            tags or [],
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


def _print_report(view: RunView, *, verbose: bool) -> None:
    console.print(
        _task_table(view.tasks, title=f"{view.suite_name}  [dim]run {view.run_id[:12]}[/dim]")
    )
    s = view.status
    console.print(
        f"[bold]{s.total} tasks:[/bold] [green]{s.passed} passed[/green], "
        f"[red]{s.failed} failed[/red], [bold red]{s.errored} errored[/bold red], "
        f"[yellow]{s.skipped} skipped[/yellow]"
    )
    if verbose:
        for t in view.tasks:
            if t.settled and t.state != "passed" and t.stdout_tail:
                console.rule(f"{t.plugin} {t.task_id[:8]} ({t.state})")
                console.print(t.stdout_tail, markup=False, highlight=False)


def _summarise_metrics(metrics: dict[str, float]) -> str:
    if "tests" in metrics:
        return f"{metrics.get('passed', 0):.0f}/{metrics['tests']:.0f} tests passed"
    return ""


if __name__ == "__main__":
    app()
