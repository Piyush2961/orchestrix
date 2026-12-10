"""Turn a suite into queue messages: which tasks exist, in what order, on which stream.

Every sharding strategy implements the same tiny interface (``plan``), so adding one is a new
class plus an entry in ``STRATEGIES``:

* ``by_task``: one message per task on the shared stream, in suite order. Idle workers pull
  the next task, so load balances itself (work stealing).
* ``round_robin``: like ``by_task``, but interleaves the suite's entries (A1 B1 C1 A2 B2 ...),
  so an entry with ``repeat: 50`` doesn't keep every worker busy before the others start.
* ``by_tag``: each task goes to ``orx:tasks:<first tag>``, read only by workers started with
  ``--tag <tag>`` (e.g. a Windows/DirectML box). Untagged tasks use the shared stream.

None of them pins a task to a named worker. A worker-specific stream would strand its
messages if that worker died before reading them, since reclaim only covers messages that
were delivered; capability tags keep every task runnable by any worker that qualifies.
"""

from __future__ import annotations

import itertools
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import ClassVar

from orchestrix.models import ShardingStrategy, Suite, TaskSpec


@dataclass(frozen=True)
class PlannedTask:
    spec: TaskSpec
    tag: str | None = None  # None: the shared stream


class Strategy(ABC):
    name: ClassVar[ShardingStrategy]

    @abstractmethod
    def plan(self, groups: list[list[TaskSpec]]) -> list[PlannedTask]:
        """Order and route the tasks. ``groups`` holds the expansion of each suite entry."""


class ByTask(Strategy):
    name = ShardingStrategy.BY_TASK

    def plan(self, groups: list[list[TaskSpec]]) -> list[PlannedTask]:
        return [PlannedTask(spec) for group in groups for spec in group]


class RoundRobin(Strategy):
    name = ShardingStrategy.ROUND_ROBIN

    def plan(self, groups: list[list[TaskSpec]]) -> list[PlannedTask]:
        rounds = itertools.zip_longest(*groups)
        return [PlannedTask(spec) for row in rounds for spec in row if spec is not None]


class ByTag(Strategy):
    name = ShardingStrategy.BY_TAG

    def plan(self, groups: list[list[TaskSpec]]) -> list[PlannedTask]:
        return [
            PlannedTask(spec, spec.tags[0] if spec.tags else None)
            for group in groups
            for spec in group
        ]


STRATEGIES: dict[ShardingStrategy, type[Strategy]] = {
    cls.name: cls for cls in (ByTask, RoundRobin, ByTag)
}


def strategy_for(sharding: ShardingStrategy) -> Strategy:
    return STRATEGIES[sharding]()


def plan_suite(suite: Suite, run_id: str) -> list[PlannedTask]:
    """Expand ``suite`` into tasks for ``run_id`` and route them with its sharding strategy."""
    return strategy_for(suite.sharding).plan(suite.to_task_groups(run_id))
