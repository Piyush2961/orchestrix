"""Entry point of the per-task child process spawned by :class:`SubprocessExecutor`.

Protocol: the ``TaskSpec`` JSON arrives on stdin and the ``TaskResult`` JSON is written to the
``--result`` file. Anything the plugin prints goes to stdout/stderr, which the parent captures
as a fallback log. Using a file (not stdout) keeps the result clean of plugin chatter.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from orchestrix.config import Settings
from orchestrix.models import TaskSpec
from orchestrix.plugins.registry import PluginRegistry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestrix.worker.child")
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--result", required=True, type=Path)
    parser.add_argument("--workdir", required=True, type=Path)
    args = parser.parse_args(argv)

    spec = TaskSpec.model_validate_json(sys.stdin.buffer.read())
    registry = PluginRegistry.from_entry_points(extra=Settings().extra_plugins)
    for name, err in registry.load_errors.items():
        print(f"orchestrix: failed to load plugin {name}: {err}", file=sys.stderr)

    result = registry.execute(spec, worker_id=args.worker_id, workdir=args.workdir)
    tmp = args.result.with_suffix(".tmp")
    tmp.write_text(result.model_dump_json(), encoding="utf-8")
    tmp.replace(args.result)  # atomic: the parent never sees a half-written file
    return 0


if __name__ == "__main__":
    sys.exit(main())
