"""Worker main loop: pull a task, run it in a child process, publish the result, then ack.

The ack comes *after* the result is published, so a worker that dies mid-task leaves the
message pending for recovery (at-least-once). Up to ``concurrency`` tasks run at once; the
worker only asks the queue for more work when it has a free slot, so tasks are never hoarded.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
from collections.abc import Callable, Sequence

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue
from orchestrix.worker.executor import Executor

log = logging.getLogger(__name__)

StartCallback = Callable[[TaskSpec], None]
ResultCallback = Callable[[TaskSpec, TaskResult], None]


def default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


class WorkerAgent:
    def __init__(
        self,
        queue: TaskQueue,
        executor: Executor,
        *,
        worker_id: str | None = None,
        tags: Sequence[str] = (),
        concurrency: int = 1,
        block_ms: int = 5000,
        on_start: StartCallback | None = None,
        on_result: ResultCallback | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self.queue = queue
        self.executor = executor
        self.worker_id = worker_id or default_worker_id()
        self.tags = list(tags)
        self.concurrency = concurrency
        self.block_ms = block_ms
        self.on_start = on_start
        self.on_result = on_result
        self.processed = 0
        self._stop = asyncio.Event()
        self._inflight: set[asyncio.Task[None]] = set()

    def stop(self) -> None:
        """Stop taking new tasks; ``run`` returns once in-flight tasks finish."""
        self._stop.set()

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    async def run(self) -> None:
        await self.queue.setup(self.tags)
        log.info(
            "worker %s ready (tags=%s, concurrency=%d)", self.worker_id, self.tags, self.concurrency
        )
        slots = asyncio.Semaphore(self.concurrency)
        try:
            while not self._stop.is_set():
                await slots.acquire()
                if self._stop.is_set():
                    slots.release()
                    break
                try:
                    deliveries = await self.queue.receive(
                        self.worker_id, self.tags, count=1, block_ms=self.block_ms
                    )
                except Exception:
                    slots.release()
                    if self._stop.is_set():
                        break
                    log.exception("receive failed; retrying in 1s")
                    await self._sleep_unless_stopped(1.0)
                    continue
                if not deliveries:
                    slots.release()
                    continue
                task = asyncio.create_task(self._handle(deliveries[0]))
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)
                task.add_done_callback(lambda _t: slots.release())
        finally:
            if self._inflight:
                await asyncio.gather(*self._inflight, return_exceptions=True)
            log.info("worker %s stopped after %d task(s)", self.worker_id, self.processed)

    async def _handle(self, delivery: Delivery) -> None:
        spec = delivery.spec
        if self.on_start:
            self.on_start(spec)
        try:
            result = await self.executor.execute(spec, worker_id=self.worker_id)
            await self.queue.publish_result(result)
            await self.queue.ack(delivery)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Leave it unacked: it stays pending and can be reclaimed by another worker.
            log.exception("task %s failed inside the worker; left pending", spec.task_id)
            return
        self.processed += 1
        if self.on_result:
            self.on_result(spec, result)

    async def _sleep_unless_stopped(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
