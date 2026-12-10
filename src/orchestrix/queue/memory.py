"""In-process :class:`TaskQueue` with the same at-least-once semantics, for tests."""

from __future__ import annotations

import asyncio
import itertools
from collections import defaultdict, deque
from collections.abc import Sequence

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue


class InMemoryQueue(TaskQueue):
    def __init__(self) -> None:
        self._ready: dict[str | None, deque[tuple[str, TaskSpec]]] = defaultdict(deque)
        self.pending: dict[str, Delivery] = {}  # message_id -> delivery, until acked
        self.results: dict[str, list[TaskResult]] = defaultdict(list)
        self._ids = itertools.count(1)
        self._changed = asyncio.Condition()

    async def setup(self, tags: Sequence[str] = ()) -> None:
        return None

    async def enqueue(self, spec: TaskSpec, *, tag: str | None = None) -> str:
        message_id = f"{next(self._ids)}-0"
        async with self._changed:
            self._ready[tag].append((message_id, spec))
            self._changed.notify_all()
        return message_id

    async def receive(
        self, consumer: str, tags: Sequence[str] = (), *, count: int = 1, block_ms: int = 5000
    ) -> list[Delivery]:
        keys: list[str | None] = [None, *tags]

        def take() -> list[Delivery]:
            out: list[Delivery] = []
            for key in keys:
                while self._ready[key] and len(out) < count:
                    message_id, spec = self._ready[key].popleft()
                    d = Delivery(stream=f"tasks:{key or ''}", message_id=message_id, spec=spec)
                    self.pending[message_id] = d
                    out.append(d)
            return out

        async with self._changed:
            try:
                await asyncio.wait_for(
                    self._changed.wait_for(lambda: any(self._ready[k] for k in keys)),
                    timeout=block_ms / 1000,
                )
            except TimeoutError:
                return []
            return take()

    async def ack(self, delivery: Delivery) -> None:
        self.pending.pop(delivery.message_id, None)

    async def publish_result(self, result: TaskResult) -> None:
        self.results[result.run_id].append(result)

    async def read_results(
        self, run_id: str, cursor: str = "0", *, block_ms: int = 1000
    ) -> tuple[list[TaskResult], str]:
        start = int(cursor)
        new = self.results[run_id][start:]
        if not new:
            await asyncio.sleep(min(block_ms, 50) / 1000)
        return new, str(start + len(new))

    async def pending_count(self, tags: Sequence[str] = ()) -> int:
        return len(self.pending)
