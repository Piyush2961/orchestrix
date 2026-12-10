"""Abstract task queue: the only thing workers and submitters know about the transport.

Delivery semantics are *at-least-once*: a message stays pending until ``ack`` is called, so a
worker that dies mid-task leaves it recoverable. Consumers must therefore tolerate duplicates
(results are keyed by ``(task_id, attempt)``).

Liveness works with leases: a worker ``renew``s the messages it is running every heartbeat. A
message whose lease has lapsed for longer than the reclaim grace period belongs to a dead
worker, and any live worker may ``reclaim`` it.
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
    deliveries: int = 1  # how many times this message has been handed out (>1 after reclaims)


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
    async def retry_later(self, delivery: Delivery, spec: TaskSpec, delay_s: float) -> None:
        """Atomically schedule ``spec`` (the next attempt) after ``delay_s`` and ack ``delivery``.

        Scheduling the same spec twice (a duplicate run of one attempt) keeps a single entry.
        """

    @abstractmethod
    async def promote_due(self, limit: int = 100) -> int:
        """Move scheduled retries whose time has come onto their task stream. Returns how many."""

    @abstractmethod
    async def renew(self, consumer: str, deliveries: Sequence[Delivery]) -> list[Delivery]:
        """Extend ``consumer``'s lease on ``deliveries``. Returns the ones it no longer owns."""

    @abstractmethod
    async def reclaim(
        self, consumer: str, tags: Sequence[str] = (), *, min_idle_s: float, count: int = 1
    ) -> list[Delivery]:
        """Take over up to ``count`` messages whose lease lapsed more than ``min_idle_s`` ago."""

    @abstractmethod
    async def dead_letter(self, delivery: Delivery, reason: str) -> None:
        """Park ``delivery`` for a human to look at, and ack it so it is never redelivered."""

    @abstractmethod
    async def heartbeat(self, worker_id: str, ttl_s: float) -> None:
        """Mark ``worker_id`` alive for the next ``ttl_s`` seconds."""

    @abstractmethod
    async def clear_heartbeat(self, worker_id: str) -> None:
        """Mark ``worker_id`` gone (clean shutdown)."""

    @abstractmethod
    async def live_workers(self) -> list[str]:
        """Ids of workers with an unexpired heartbeat."""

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
