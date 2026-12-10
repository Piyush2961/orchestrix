"""In-process :class:`TaskQueue` with the same at-least-once semantics, for tests.

Leases, reclaiming, delayed retries and heartbeats behave like the Redis implementation; the
clock is injectable so tests can make leases lapse without sleeping.
"""

from __future__ import annotations

import asyncio
import itertools
import time
from collections import defaultdict, deque
from collections.abc import Callable, Sequence
from dataclasses import replace

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue


def _stream(tag: str | None) -> str:
    return f"tasks:{tag or ''}"


def _tag(stream: str) -> str | None:
    return stream.removeprefix("tasks:") or None


class InMemoryQueue(TaskQueue):
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self._ready: dict[str | None, deque[tuple[str, TaskSpec]]] = defaultdict(deque)
        self.pending: dict[str, Delivery] = {}  # message_id -> delivery, until acked
        self.owner: dict[str, str] = {}  # message_id -> consumer holding the lease
        self._touched: dict[str, float] = {}  # message_id -> last delivery/renewal time
        self.delayed: dict[str, tuple[float, str, TaskSpec]] = {}  # member -> (due, stream, spec)
        self.dead: list[tuple[Delivery, str]] = []
        self.heartbeats: dict[str, float] = {}  # worker_id -> expiry
        self.results: dict[str, list[TaskResult]] = defaultdict(list)
        self.cancelled: set[str] = set()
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
                    d = Delivery(stream=_stream(key), message_id=message_id, spec=spec)
                    self._lease(d, consumer)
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
        self.owner.pop(delivery.message_id, None)
        self._touched.pop(delivery.message_id, None)

    async def retry_later(self, delivery: Delivery, spec: TaskSpec, delay_s: float) -> None:
        member = f"{delivery.stream}\n{spec.model_dump_json()}"
        self.delayed[member] = (self.clock() + max(0.0, delay_s), delivery.stream, spec)
        await self.ack(delivery)

    async def promote_due(self, limit: int = 100) -> int:
        now = self.clock()
        due = sorted(
            ((d, m) for m, (d, _s, _spec) in self.delayed.items() if d <= now),
        )[:limit]
        for _due, member in due:
            _d, stream, spec = self.delayed.pop(member)
            await self.enqueue(spec, tag=_tag(stream))
        return len(due)

    async def renew(self, consumer: str, deliveries: Sequence[Delivery]) -> list[Delivery]:
        lost = []
        for d in deliveries:
            if self.owner.get(d.message_id) == consumer:
                self._touched[d.message_id] = self.clock()
            else:
                lost.append(d)
        return lost

    async def reclaim(
        self, consumer: str, tags: Sequence[str] = (), *, min_idle_s: float, count: int = 1
    ) -> list[Delivery]:
        streams = {_stream(t) for t in [None, *tags]}
        now = self.clock()
        claimed: list[Delivery] = []
        for message_id, d in list(self.pending.items()):
            if len(claimed) >= count:
                break
            if d.stream in streams and now - self._touched[message_id] > min_idle_s:
                taken = replace(d, deliveries=d.deliveries + 1)
                self._lease(taken, consumer)
                claimed.append(taken)
        return claimed

    async def dead_letter(self, delivery: Delivery, reason: str) -> None:
        self.dead.append((delivery, reason))
        await self.ack(delivery)

    async def heartbeat(self, worker_id: str, ttl_s: float) -> None:
        self.heartbeats[worker_id] = self.clock() + ttl_s

    async def clear_heartbeat(self, worker_id: str) -> None:
        self.heartbeats.pop(worker_id, None)

    async def live_workers(self) -> list[str]:
        now = self.clock()
        return sorted(w for w, expiry in self.heartbeats.items() if expiry > now)

    async def publish_result(self, result: TaskResult) -> None:
        self.results[result.run_id].append(result)

    async def read_results(
        self, run_id: str, cursor: str = "0", *, block_ms: int | None = 1000
    ) -> tuple[list[TaskResult], str]:
        start = int(cursor)
        new = self.results[run_id][start:]
        if not new and block_ms is not None:
            await asyncio.sleep(min(block_ms, 50) / 1000)
        return new, str(start + len(new))

    async def cancel_run(self, run_id: str) -> None:
        self.cancelled.add(run_id)

    async def is_cancelled(self, run_id: str) -> bool:
        return run_id in self.cancelled

    async def pending_count(self, tags: Sequence[str] = ()) -> int:
        return len(self.pending)

    def _lease(self, delivery: Delivery, consumer: str) -> None:
        self.pending[delivery.message_id] = delivery
        self.owner[delivery.message_id] = consumer
        self._touched[delivery.message_id] = self.clock()
