"""JUnit XML, the format Jenkins (``junit 'reports/*.xml'``), GitLab and most CI systems read.

One ``<testcase>`` per task. Its ``name`` is the task's stable name, so CI can follow a task
across builds (Jenkins' test trend graph and per-test history). ``classname`` is
``<suite>.<plugin>``, which Jenkins shows as package and class.

==========  ===========================================================
task state  JUnit element
==========  ===========================================================
passed      (none)
failed      ``<failure>``: the check ran and did not pass
error       ``<error type="error">``: it could not run properly
timeout     ``<error type="timeout">``
skipped     ``<skipped>``; also tasks that never finished
==========  ===========================================================

The output tail goes into ``<system-out>``, after a few lines of context (plugin, worker,
attempts, metrics).
"""

from __future__ import annotations

import re
import socket
import xml.etree.ElementTree as ET

from orchestrix.controller.schemas import RunView, TaskView
from orchestrix.reporters.base import (
    FileReporter,
    format_metric,
    run_duration_s,
    strip_ansi,
    task_label,
)

# Characters XML 1.0 cannot carry, even escaped (most control characters).
_INVALID_XML = re.compile(r"[^\x09\x0a\x0d\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")
MESSAGE_CHARS = 500


def xml_safe(text: str) -> str:
    return _INVALID_XML.sub("\ufffd", strip_ansi(text))


def _classname(run: RunView, task: TaskView) -> str:
    # Jenkins splits classname at the last dot into package and class.
    suite = re.sub(r"[.\s]+", "_", run.suite_name.strip()) or "suite"
    return f"{suite}.{task.plugin}"


def _seconds(ms: float | None) -> str:
    return f"{(ms or 0.0) / 1000:.3f}"


def _context(task: TaskView) -> str:
    lines = [f"plugin: {task.plugin}", f"task_id: {task.task_id}", f"attempts: {task.attempts}"]
    if task.worker_id:
        lines.append(f"worker: {task.worker_id}")
    if task.tags:
        lines.append(f"tags: {', '.join(task.tags)}")
    lines += [f"metric {k}: {format_metric(v)}" for k, v in sorted(task.metrics.items())]
    lines += [f"label {k}: {v}" for k, v in sorted(task.labels.items())]
    return "\n".join(lines)


def _message(task: TaskView, default: str) -> str:
    first = (task.error or default).strip().splitlines()
    msg = first[0] if first else default
    return xml_safe(msg[:MESSAGE_CHARS])


def build(run: RunView) -> ET.Element:
    s = run.status
    tasks = run.tasks
    failures = sum(t.state == "failed" for t in tasks)
    errors = sum(t.state in ("error", "timeout") for t in tasks)
    skipped = sum(t.state == "skipped" or not t.settled for t in tasks)
    duration = run_duration_s(run)
    total_time = (
        f"{duration:.3f}"
        if duration is not None
        else _seconds(sum(t.duration_ms or 0 for t in tasks))
    )
    counts = {
        "tests": str(len(tasks)),
        "failures": str(failures),
        "errors": str(errors),
        "skipped": str(skipped),
        "time": total_time,
    }
    root = ET.Element("testsuites", {"name": xml_safe(run.suite_name), **counts})
    suite = ET.SubElement(
        root,
        "testsuite",
        {
            "name": xml_safe(run.suite_name),
            **counts,
            "timestamp": s.created_at.replace(microsecond=0, tzinfo=None).isoformat(),
            "hostname": socket.gethostname(),
            "id": run.run_id,
        },
    )
    props = ET.SubElement(suite, "properties")
    for key, value in (
        ("run_id", run.run_id),
        ("state", s.state),
        ("sharding", str(run.sharding)),
        ("commit", run.commit),
    ):
        if value:
            ET.SubElement(props, "property", {"name": key, "value": xml_safe(value)})

    for task in tasks:
        case = ET.SubElement(
            suite,
            "testcase",
            {
                "classname": xml_safe(_classname(run, task)),
                "name": xml_safe(task_label(task)),
                "time": _seconds(task.duration_ms),
            },
        )
        detail = xml_safe(task.error or "")  # (the output tail is in <system-out>)
        if not task.settled:
            ET.SubElement(case, "skipped", {"message": "not finished when the report was made"})
        elif task.state == "failed":
            el = ET.SubElement(
                case, "failure", {"message": _message(task, "failed"), "type": "failed"}
            )
            el.text = detail
        elif task.state in ("error", "timeout"):
            el = ET.SubElement(
                case, "error", {"message": _message(task, task.state), "type": task.state}
            )
            el.text = detail
        elif task.state == "skipped":
            ET.SubElement(case, "skipped", {"message": _message(task, "skipped")})
        out = ET.SubElement(case, "system-out")
        out.text = xml_safe(
            _context(task) + ("\n\n" + task.stdout_tail if task.stdout_tail else "")
        )
    return root


def render(run: RunView) -> str:
    root = build(run)
    ET.indent(root)
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="unicode") + "\n"


class JUnitReporter(FileReporter):
    name = "junit"

    def render(self, run: RunView) -> str:
        return render(run)
