"""``orx`` command-line interface."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Annotated

import typer
from pydantic import ValidationError
from rich.console import Console
from rich.table import Table

from orchestrix import __version__
from orchestrix.local_runner import LocalRunner, RunReport
from orchestrix.models import Suite, TaskResult, TaskSpec
from orchestrix.plugins.registry import PluginRegistry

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
    registry = PluginRegistry.from_entry_points()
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
    _check_plugins(suite, PluginRegistry.from_entry_points())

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
    jobs: Annotated[int, typer.Option("--jobs", "-j", min=1, help="Parallel tasks (local)")] = 1,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show output tail of non-passing tasks")
    ] = False,
) -> None:
    """Run a suite. Exits non-zero if any task failed or errored."""
    if not local:
        console.print(
            "[yellow]Distributed mode needs the controller (Phase 5). Use --local for now.[/yellow]"
        )
        raise typer.Exit(code=2)

    suite = _load_suite(suite_path)
    registry = PluginRegistry.from_entry_points()
    _check_plugins(suite, registry)

    total = len(suite.to_task_specs("count"))
    done = 0

    def on_result(spec: TaskSpec, result: TaskResult) -> None:
        nonlocal done
        done += 1
        style = STATUS_STYLE[result.status]
        console.print(
            f"[dim]{done:>3}/{total}[/dim] [{style}]{result.status:<7}[/{style}] {spec.plugin}"
            f" [dim]{result.duration_ms:.0f} ms[/dim]"
        )

    runner = LocalRunner(registry, jobs=jobs, workdir=Path.cwd(), on_result=on_result)
    with console.status(f"Running {suite.name} ({total} tasks, {jobs} job(s))..."):
        report = runner.run(suite)

    _print_report(report, verbose=verbose)
    raise typer.Exit(code=0 if report.ok else 1)


def _print_report(report: RunReport, *, verbose: bool) -> None:
    table = Table(title=f"{report.suite.name}  [dim]run {report.status.run_id[:12]}[/dim]")
    for col in ("#", "plugin", "status", "attempts", "duration", "details"):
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
