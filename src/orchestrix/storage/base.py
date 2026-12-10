"""The interface every long-term result store implements."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import ClassVar

from orchestrix.controller.schemas import RunRecord
from orchestrix.models import TaskResult


class ResultSink(ABC):
    """Somewhere the controller writes runs and their task results.

    ``write`` must be idempotent: after a failure or a controller restart the same results are
    written again, so a store keeps the first write of each attempt (results are at-least-once).
    """

    name: ClassVar[str]

    @abstractmethod
    async def write(self, run: RunRecord, results: Sequence[TaskResult]) -> None:
        """Store the run as it is now, plus ``results`` (any mix of attempts, maybe repeated)."""

    @abstractmethod
    async def ping(self) -> bool:
        """Whether the store answers (for ``/health``)."""

    async def close(self) -> None:  # noqa: B027 - optional hook
        """Release connections."""
