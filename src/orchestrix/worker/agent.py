"""Worker main loop: pull a task, run it in a child process, publish the result, then ack.

The ack comes *after* the result is published, so a worker that dies mid-task leaves the
message pending for recovery (at-least-once). Up to ``concurrency`` tasks run at once; the
worker only asks the queue for more work when it has a free slot, so tasks are never hoarded.

Alongside the main loop each worker runs:

* a **heartbeat**: every ``heartbeat_interval_s`` it refreshes ``orx:hb:<id>`` and renews the
  leases on its in-flight messages, so they never look abandoned while it is alive;
* a **reaper**: when it has a free slot it takes over messages whose lease lapsed more than
  ``reclaim_grace_s`` ago (their worker died) and runs them itself;
* a **retry scheduler**: it moves retries whose backoff has elapsed back onto the queue.

Every worker does all three, so there is no single point of failure to babysit. A task that
keeps killing the workers that run it is dead-lettered after ``max_deliveries`` runs instead
of taking down the whole fleet one worker at a time.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
import time
from collections.abc import Callable, Coroutine, Sequence
from typing import Any

from orchestrix.events import EventBus, TaskFinished, TaskStarted
from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue
from orchestrix.worker.executor import Executor
from orchestrix.worker.retry import RetryPolicy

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
        retry: RetryPolicy | None = None,
        heartbeat_interval_s: float = 5.0,
        heartbeat_ttl_s: float = 15.0,
        reclaim_grace_s: float = 30.0,
        reclaim_interval_s: float = 5.0,
        retry_poll_s: float = 0.5,
        max_deliveries: int = 3,
        shutdown_timeout_s: float = 30.0,
        on_start: StartCallback | None = None,
        on_result: ResultCallback | None = None,
        events: EventBus | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if reclaim_grace_s <= heartbeat_interval_s:
            raise ValueError("reclaim_grace_s must be greater than heartbeat_interval_s")
        self.queue = queue
        self.executor = executor
        self.worker_id = worker_id or default_worker_id()
        self.tags = list(tags)
        self.concurrency = concurrency
        self.block_ms = block_ms
        self.retry = retry or RetryPolicy()
        self.heartbeat_interval_s = heartbeat_interval_s
        self.heartbeat_ttl_s = heartbeat_ttl_s
        self.reclaim_grace_s = reclaim_grace_s
        self.reclaim_interval_s = reclaim_interval_s
        self.retry_poll_s = retry_poll_s
        self.max_deliveries = max_deliveries
        self.shutdown_timeout_s = shutdown_timeout_s
        self.on_start = on_start
        self.on_result = on_result
        #: TaskStarted / TaskFinished for every attempt this worker runs.
        self.events = events or EventBus()
        self.processed = 0
        self.reclaimed = 0
        self.retries_scheduled = 0
        self._stop = asyncio.Event()
        self._inflight: set[asyncio.Task[None]] = set()
        self._leases: dict[str, Delivery] = {}  # message_id -> delivery being run
        self._next_reclaim = 0.0

    def stop(self) -> None:
        """Stop taking new tasks; ``run`` returns once in-flight tasks finish (or time out)."""
        self._stop.set()

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    async def run(self) -> None:
        await self.queue.setup(self.tags)
        await self.queue.heartbeat(self.worker_id, self.heartbeat_ttl_s)
        log.info(
            "worker %s ready (tags=%s, concurrency=%d)", self.worker_id, self.tags, self.concurrency
        )
        background = [
            asyncio.create_task(self._every(self.heartbeat_interval_s, self._beat)),
            asyncio.create_task(self._every(self.retry_poll_s, self._promote)),
        ]
        slots = asyncio.Semaphore(self.concurrency)
        try:
            while not self._stop.is_set():
                if not await self._acquire_unless_stopped(slots):
                    break
                try:
                    deliveries = await self._next_deliveries()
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
            # Heartbeats keep running while draining, so in-flight leases stay valid.
            await self._drain()
            for bg in background:
                bg.cancel()
            await asyncio.gather(*background, return_exceptions=True)
            with contextlib.suppress(Exception):
                await self.queue.clear_heartbeat(self.worker_id)
            log.info("worker %s stopped after %d task(s)", self.worker_id, self.processed)

    async def _next_deliveries(self) -> list[Delivery]:
        """Reclaim an abandoned message if it's time to look, else wait for a new one."""
        if time.monotonic() >= self._next_reclaim:
            claimed = await self.queue.reclaim(
                self.worker_id, self.tags, min_idle_s=self.reclaim_grace_s, count=1
            )
            if claimed:
                self.reclaimed += 1
                d = claimed[0]
                log.warning(
                    "reclaimed task %s (delivery #%d): its worker stopped heartbeating",
                    d.spec.task_id,
                    d.deliveries,
                )
                return claimed  # look again straight away: there may be more
            self._next_reclaim = time.monotonic() + self.reclaim_interval_s
        # Don't block past the next reclaim check.
        block_ms = min(self.block_ms, max(1, int(self.reclaim_interval_s * 1000)))
        return await self.queue.receive(self.worker_id, self.tags, count=1, block_ms=block_ms)

    async def _handle(self, delivery: Delivery) -> None:
        spec = delivery.spec
        self._leases[delivery.message_id] = delivery
        try:
            if delivery.deliveries > self.max_deliveries:
                await self._give_up(delivery)
                return
            if await self.queue.is_cancelled(spec.run_id):
                result = TaskResult.for_spec(
                    spec, status="skipped", worker_id=self.worker_id, error="run cancelled"
                )
                retry = False
            else:
                if self.on_start:
                    self.on_start(spec)
                self.events.emit(TaskStarted(spec, self.worker_id))
                result = await self.executor.execute(spec, worker_id=self.worker_id)
                retry = self.retry.should_retry(spec, result)
            if retry:
                result = result.model_copy(update={"final": False})
            await self.queue.publish_result(result)
            if retry:
                delay = self.retry.delay(spec.attempt)
                await self.queue.retry_later(delivery, spec.next_attempt(), delay)
                self.retries_scheduled += 1
                log.info(
                    "task %s attempt %d %s; retrying in %.1fs",
                    spec.task_id,
                    spec.attempt,
                    result.status,
                    delay,
                )
            else:
                await self.queue.ack(delivery)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Leave it unacked: its lease lapses and another worker reclaims it.
            log.exception("task %s failed inside the worker; left pending", spec.task_id)
            return
        finally:
            self._leases.pop(delivery.message_id, None)
        self.processed += 1
        self.events.emit(TaskFinished(spec, result, name=spec.name, plugin=spec.plugin))
        if self.on_result:
            self.on_result(spec, result)

    async def _give_up(self, delivery: Delivery) -> None:
        """A message that has been handed out too often is probably killing its workers."""
        spec = delivery.spec
        reason = (
            f"abandoned after {delivery.deliveries - 1} run(s): each worker running it died "
            "or was killed before reporting a result"
        )
        log.error("task %s: %s; dead-lettered", spec.task_id, reason)
        result = TaskResult.for_spec(spec, status="error", worker_id=self.worker_id, error=reason)
        await self.queue.publish_result(result)
        await self.queue.dead_letter(delivery, reason)

    async def _beat(self) -> None:
        await self.queue.heartbeat(self.worker_id, self.heartbeat_ttl_s)
        for lost in await self.queue.renew(self.worker_id, list(self._leases.values())):
            # Another worker reclaimed it (we were presumed dead). Both runs will report;
            # consumers dedupe, so just note it.
            log.warning("lost the lease on task %s to another worker", lost.spec.task_id)

    async def _promote(self) -> None:
        if n := await self.queue.promote_due():
            log.debug("re-enqueued %d due retr%s", n, "y" if n == 1 else "ies")

    async def _drain(self) -> None:
        if not self._inflight:
            return
        log.info("waiting up to %.0fs for %d task(s)", self.shutdown_timeout_s, len(self._inflight))
        _done, pending = await asyncio.wait(self._inflight, timeout=self.shutdown_timeout_s)
        if pending:
            log.warning(
                "abandoning %d task(s) still running; another worker will reclaim them",
                len(pending),
            )
            for task in pending:
                task.cancel()  # the executor kills the child process tree
            await asyncio.gather(*pending, return_exceptions=True)

    async def _every(self, interval_s: float, fn: Callable[[], Coroutine[Any, Any, None]]) -> None:
        while True:
            await asyncio.sleep(interval_s)
            try:
                await fn()
            except Exception:
                log.exception("%s failed", fn.__name__)

    async def _acquire_unless_stopped(self, slots: asyncio.Semaphore) -> bool:
        """Wait for a free slot; False (holding none) if ``stop`` is called first."""
        acquire = asyncio.ensure_future(slots.acquire())
        stopped = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({acquire, stopped}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopped.cancel()
            if not acquire.done():
                acquire.cancel()
        if acquire.done() and not acquire.cancelled():
            if not self._stop.is_set():
                return True
            slots.release()
        return False

    async def _sleep_unless_stopped(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
