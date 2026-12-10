"""The terminal report ``orx run`` / ``orx report`` print: a Rich table and a summary line."""

from __future__ import annotations

from rich.console import Console
from rich.table import Table

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.reporters.base import Reporter, format_metric

STATUS_STYLE = {
    "passed": "green",
    "failed": "red",
    "error": "bold red",
    "timeout": "magenta",
    "skipped": "yellow",
    "queued": "dim",
    "retrying": "yellow",
}


def summarise_metrics(metrics: dict[str, float]) -> str:
    if "tests" in metrics:
        return f"{metrics.get('passed', 0):.0f}/{metrics['tests']:.0f} tests passed"
    if "p95_ms" in metrics:
        return ", ".join(
            f"{k} {format_metric(metrics[k])}" for k in ("p50_ms", "p95_ms") if k in metrics
        )
    per_batch = [k for k in metrics if k.startswith("bs") and k.endswith(".p95_ms")]
    if per_batch:  # several batch sizes: bs1.p95_ms, bs8.p95_ms, ...
        return ", ".join(
            f"{k.removesuffix('.p95_ms')} p95 {format_metric(metrics[k])} ms"
            for k in sorted(per_batch, key=lambda k: int(k[2:].split(".")[0]))
        )
    return ""


def task_table(tasks: list[TaskView], *, numbered: bool = True, title: str | None = None) -> Table:
    table = Table(title=title)
    columns = ["task", "status", "attempts", "duration", "worker", "details"]
    for col in ["#", *columns] if numbered else columns:
        table.add_column(col, overflow="fold")
    for i, t in enumerate(tasks, start=1):
        style = STATUS_STYLE[t.state]
        row = [
            t.name or t.plugin,
            f"[{style}]{t.state}[/{style}]",
            str(t.attempts),
            f"{t.duration_ms:,.0f} ms" if t.duration_ms is not None else "",
            t.worker_id or "",
            t.error or summarise_metrics(t.metrics),
        ]
        table.add_row(*([str(i), *row] if numbered else row))
    return table


class ConsoleReporter(Reporter):
    name = "console"

    def __init__(self, console: Console | None = None, *, verbose: bool = False) -> None:
        self.console = console or Console()
        self.verbose = verbose

    def report(self, run: RunView) -> str:
        out = self.console
        out.print(
            task_table(run.tasks, title=f"{run.suite_name}  [dim]run {run.run_id[:12]}[/dim]")
        )
        s = run.status
        out.print(
            f"[bold]{s.total} tasks:[/bold] [green]{s.passed} passed[/green], "
            f"[red]{s.failed} failed[/red], [bold red]{s.errored} errored[/bold red], "
            f"[yellow]{s.skipped} skipped[/yellow]"
        )
        if self.verbose:
            for t in run.tasks:
                if t.settled and t.state != "passed" and t.stdout_tail:
                    out.rule(f"{t.name or t.plugin} {t.task_id[:8]} ({t.state})")
                    out.print(t.stdout_tail, markup=False, highlight=False)
        return "terminal"
