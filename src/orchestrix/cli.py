"""``orx`` command-line interface. Phase 1 only validates suites; later phases add run/status."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Annotated

import typer
from pydantic import ValidationError
from rich.console import Console
from rich.table import Table

from orchestrix import __version__
from orchestrix.models import Suite

app = typer.Typer(help="Orchestrix: distributed, plugin-based automation.", no_args_is_help=True)
console = Console()


@app.command()
def version() -> None:
    """Print the Orchestrix version."""
    console.print(f"orchestrix {__version__}")


@app.command()
def validate(
    suite_path: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)],
) -> None:
    """Validate a suite YAML file and show the tasks it expands to."""
    try:
        suite = Suite.from_yaml(suite_path)
    except (ValidationError, ValueError) as exc:
        console.print(f"[red]Invalid suite:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    specs = suite.to_task_specs(run_id=uuid.uuid4().hex)
    table = Table(title=f"{suite.name} ({len(specs)} tasks, sharding={suite.sharding.value})")
    for col in ("#", "plugin", "timeout_s", "retries", "tags"):
        table.add_column(col)
    for i, spec in enumerate(specs, start=1):
        table.add_row(
            str(i), spec.plugin, str(spec.timeout_s), str(spec.max_retries), ",".join(spec.tags)
        )
    console.print(table)


if __name__ == "__main__":
    app()
