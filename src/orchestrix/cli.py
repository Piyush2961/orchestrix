"""``orx`` command-line interface."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Annotated

import typer
from pydantic import ValidationError
from redis.exceptions import RedisError
from rich.console import Console
from rich.logging import RichHandler
from rich.table import Table

from orchestrix import __version__
from orchestrix.config import Settings
from orchestrix.local_runner import LocalRunner, RunReport
from orchestrix.models import Suite, TaskResult, TaskSpec
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue.redis_streams import RedisStreamsQueue
from orchestrix.submitter import enqueue_suite, wait_for_results
from orchestrix.worker.agent import WorkerAgent, default_worker_id
from orchestrix.worker.executor import SubprocessExecutor
from orchestrix.worker.retry import RetryPolicy

app = typer.Typer(help="Orchestrix: distributed, plugin-based automation.", no_args_is_help=True)
console = Console()

STATUS_STYLE = {
    "passed": "green",
    "failed": "red",
    "error": "bold red",
    "timeout": "magenta",
    "skipped": "yellow",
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
        bool, typer.Option("--local", help="Run in-process instead of on workers")
    ] = False,
    jobs: Annotated[int, typer.Option("--jobs", "-j", min=1, help="Parallel tasks (local)")] = 1,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show output tail of non-passing tasks")
    ] = False,
) -> None:
    """Run a suite on the workers (or --local). Exits non-zero if any task failed or errored."""
    suite = _load_suite(suite_path)
    registry = _registry()
    _check_plugins(suite, registry)

    total = len(suite.to_task_specs("count"))
    done = 0

    def on_result(spec: TaskSpec, result: TaskResult) -> None:
        nonlocal done
        done += 1
        style = STATUS_STYLE[result.status]
        console.print(
            f"[dim]{done:>3}/{total}[/dim] [{style}]{result.status:<7}[/{style}] {spec.plugin}"
            f" [dim]{result.duration_ms:.0f} ms on {result.worker_id}[/dim]"
        )

    def on_attempt(spec: TaskSpec, result: TaskResult) -> None:
        console.print(
            f"    [yellow]retry[/yellow]   {spec.plugin} [dim]attempt {result.attempt + 1}"
            f" {result.status} on {result.worker_id}: {result.error or ''}[/dim]",
            highlight=False,
        )

    if local:
        runner = LocalRunner(
            registry,
            jobs=jobs,
            workdir=Path.cwd(),
            retry=_retry_policy(Settings()),
            on_result=on_result,
        )
        with console.status(f"Running {suite.name} ({total} tasks, {jobs} job(s))..."):
            report = runner.run(suite)
    else:
        report = asyncio.run(_run_distributed(suite, on_result, on_attempt))

    _print_report(report, verbose=verbose)
    raise typer.Exit(code=0 if report.ok else 1)


async def _run_distributed(
    suite: Suite,
    on_result: Callable[[TaskSpec, TaskResult], None],
    on_attempt: Callable[[TaskSpec, TaskResult], None],
) -> RunReport:
    settings = Settings()
    queue = _queue(settings)
    try:
        try:
            report = await enqueue_suite(queue, suite)
        except RedisError as exc:
            console.print(f"[red]Cannot reach Redis at {settings.redis_url}:[/red] {exc}")
            raise typer.Exit(code=2) from exc
        console.print(
            f"Enqueued run [bold]{report.status.run_id}[/bold] "
            f"({report.status.total} tasks). Waiting for workers..."
        )
        return await wait_for_results(queue, report, on_result=on_result, on_attempt=on_attempt)
    finally:
        await queue.close()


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
    """List workers with a live heartbeat."""
    settings = Settings()

    async def live() -> list[str]:
        queue = _queue(settings)
        try:
            return await queue.live_workers()
        finally:
            await queue.close()

    try:
        ids = asyncio.run(live())
    except RedisError as exc:
        console.print(f"[red]Cannot reach Redis at {settings.redis_url}:[/red] {exc}")
        raise typer.Exit(code=2) from exc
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


def _print_report(report: RunReport, *, verbose: bool) -> None:
    table = Table(title=f"{report.suite.name}  [dim]run {report.status.run_id[:12]}[/dim]")
    for col in ("#", "plugin", "status", "attempts", "duration", "worker", "details"):
        table.add_column(col, overflow="fold")
    for i, spec in enumerate(report.specs, start=1):
        res = report.results[spec.task_id]
        style = STATUS_STYLE[res.status]
        details = res.error or _summarise_metrics(res.metrics)
        table.add_row(
            str(i),
            spec.plugin,
            f"[{style}]{res.status}[/{style}]",
            str(report.attempts[spec.task_id]),
            f"{res.duration_ms:,.0f} ms",
            res.worker_id,
            details,
        )
    console.print(table)

    s = report.status
    console.print(
        f"[bold]{s.total} tasks:[/bold] [green]{s.passed} passed[/green], "
        f"[red]{s.failed} failed[/red], [bold red]{s.errored} errored[/bold red], "
        f"[yellow]{s.skipped} skipped[/yellow]"
    )

    if verbose:
        for spec in report.specs:
            res = report.results[spec.task_id]
            if res.status != "passed" and res.stdout_tail:
                console.rule(f"{spec.plugin} {spec.task_id[:8]} ({res.status})")
                console.print(res.stdout_tail, markup=False, highlight=False)


def _summarise_metrics(metrics: dict[str, float]) -> str:
    if "tests" in metrics:
        return f"{metrics.get('passed', 0):.0f}/{metrics['tests']:.0f} tests passed"
    return ""


if __name__ == "__main__":
    app()
