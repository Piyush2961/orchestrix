"""Abstract task queue: the only thing workers and submitters know about the transport.

Delivery semantics are *at-least-once*: a message stays pending until ``ack`` is called, so a
worker that dies mid-task leaves it recoverable. Consumers must therefore tolerate duplicates
(results are keyed by ``(task_id, attempt)``).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass

from orchestrix.models import ShardingStrategy, TaskResult, TaskSpec


@dataclass(frozen=True)
class Delivery:
    """One task handed to one consumer. Pass it back to ``ack`` once the result is stored."""

    stream: str
    message_id: str
    spec: TaskSpec


def routing_tag(spec: TaskSpec, sharding: ShardingStrategy) -> str | None:
    """Which tagged stream a task goes to: its first tag under ``by_tag`` sharding, else none.

    Untagged streams are read by every worker; ``orx:tasks:<tag>`` only by workers started
    with that tag (e.g. ``windows`` or ``gpu``).
    """
    if sharding is ShardingStrategy.BY_TAG and spec.tags:
        return spec.tags[0]
    return None


class TaskQueue(ABC):
    @abstractmethod
    async def setup(self, tags: Sequence[str] = ()) -> None:
        """Create streams/consumer groups for the untagged stream and ``tags``. Idempotent."""

    @abstractmethod
    async def enqueue(self, spec: TaskSpec, *, tag: str | None = None) -> str:
        """Add a task to the untagged stream (or the ``tag`` stream). Returns the message id."""

    @abstractmethod
    async def receive(
        self, consumer: str, tags: Sequence[str] = (), *, count: int = 1, block_ms: int = 5000
    ) -> list[Delivery]:
        """Claim up to ``count`` new tasks for ``consumer``, waiting up to ``block_ms``."""

    @abstractmethod
    async def ack(self, delivery: Delivery) -> None:
        """Mark a delivery as done so it is never redelivered."""

    @abstractmethod
    async def publish_result(self, result: TaskResult) -> None:
        """Make a result visible to whoever is tracking the run."""

    @abstractmethod
    async def read_results(
        self, run_id: str, cursor: str = "0", *, block_ms: int = 1000
    ) -> tuple[list[TaskResult], str]:
        """Results of ``run_id`` published after ``cursor``. Returns them and the new cursor."""

    @abstractmethod
    async def pending_count(self, tags: Sequence[str] = ()) -> int:
        """Delivered-but-unacked messages across the untagged and ``tags`` streams."""

    async def close(self) -> None:  # noqa: B027 - optional hook
        """Release connections."""
