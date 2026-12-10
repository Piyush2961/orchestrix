"""Reporters turn a finished run into output: the terminal, JUnit XML, HTML, Markdown, GitHub.

They subscribe to the run's :class:`~orchestrix.events.RunCompleted` event (see
:meth:`Reporter.attach`), so the code that runs suites never needs to know which reports were
asked for.
"""

from orchestrix.reporters.base import FileReporter, Reporter, ReporterError
from orchestrix.reporters.console import ConsoleReporter
from orchestrix.reporters.github import GitHubReporter
from orchestrix.reporters.html import HtmlReporter
from orchestrix.reporters.junit import JUnitReporter
from orchestrix.reporters.markdown import MarkdownReporter

__all__ = [
    "ConsoleReporter",
    "FileReporter",
    "GitHubReporter",
    "HtmlReporter",
    "JUnitReporter",
    "MarkdownReporter",
    "Reporter",
    "ReporterError",
]
