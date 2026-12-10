"""The event bus, and that the runners publish the events reporters rely on."""

from __future__ import annotations

import asyncio
import threading
from pathlib import Path
from typing import Any

import pytest

from orchestrix.controller.run_tracker import RunTracker
from orchestrix.controller.schemas import RunView
from orchestrix.controller.store import InMemoryRunStore
from orchestrix.events import EventBus, RunCompleted, RunStarted, TaskFinished, TaskStarted
from orchestrix.local_runner import LocalRunner
from orchestrix.models import RunStatus, ShardingStrategy, Suite
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue import InMemoryQueue
from orchestrix.worker.agent import WorkerAgent
from orchestrix.worker.retry import RetryPolicy
from tests.unit.test_worker_agent import FakeExecutor


def view(run_id: str = "r1") -> RunView:
    return RunView(
        suite_name="s",
        sharding=ShardingStrategy.BY_TASK,
        status=RunStatus(run_id=run_id),
        tasks=[],
    )


def record(bus: EventBus, into: list[Any], *kinds: type[Any]) -> None:
    for kind in kinds:
        bus.subscribe(kind, into.append)


def test_handlers_run_in_order_and_only_for_their_type() -> None:
    bus = EventBus()
    seen: list[str] = []
    bus.subscribe(RunCompleted, lambda e: seen.append(f"a:{e.run.run_id}"))
    bus.subscribe(RunCompleted, lambda e: seen.append(f"b:{e.run.run_id}"))
    bus.subscribe(RunStarted, lambda e: seen.append("started"))

    bus.emit(RunCompleted(view("x")))
    assert seen == ["a:x", "b:x"]
    assert bus.has_subscribers(RunStarted) and not bus.has_subscribers(TaskStarted)


def test_unsubscribe() -> None:
    bus = EventBus()
    seen: list[RunCompleted] = []
    off = bus.subscribe(RunCompleted, seen.append)
    off()
    off()  # twice is harmless
    bus.emit(RunCompleted(view()))
    assert seen == []


def test_a_failing_handler_does_not_stop_the_others() -> None:
    errors: list[tuple[Any, Exception]] = []
    bus = EventBus(on_error=lambda event, _h, exc: errors.append((event, exc)))
    seen: list[RunCompleted] = []

    def boom(_e: RunCompleted) -> None:
        raise RuntimeError("reporter broke")

    bus.subscribe(RunCompleted, boom)
    bus.subscribe(RunCompleted, seen.append)
    event = RunCompleted(view())
    bus.emit(event)

    assert seen == [event]
    assert [(e, str(x)) for e, x in errors] == [(event, "reporter broke")]


def test_default_error_handler_logs(caplog: pytest.LogCaptureFixture) -> None:
    bus = EventBus()

    def boom(_e: RunCompleted) -> None:
        raise ValueError("nope")

    bus.subscribe(RunCompleted, boom)
    bus.emit(RunCompleted(view()))
    assert "RunCompleted handler" in caplog.text and "nope" in caplog.text


async def test_emit_async_runs_handlers_off_the_event_loop() -> None:
    bus = EventBus()
    threads: list[int] = []
    bus.subscribe(RunCompleted, lambda _e: threads.append(threading.get_ident()))
    await bus.emit_async(RunCompleted(view()))
    assert threads and threads[0] != threading.get_ident()


def test_local_runner_publishes_every_step(tmp_path: Path) -> None:
    bus = EventBus()
    events: list[Any] = []
    record(bus, events, RunStarted, TaskStarted, TaskFinished, RunCompleted)
    suite = Suite.model_validate(
        {
            "name": "evt",
            "tasks": [
                {"plugin": "shell", "name": "ok", "params": {"command": ["true"]}},
                {
                    "plugin": "shell",
                    "name": "slow",
                    "params": {"command": ["sleep", "5"]},
                    "timeout_s": 1,
                    "max_retries": 1,
                },
            ],
        }
    )
    runner = LocalRunner(
        PluginRegistry.from_entry_points(),
        workdir=tmp_path,
        retry=RetryPolicy(base_s=0, jitter=0),
        events=bus,
    )
    runner.run(suite, commit="abc")

    kinds = [type(e).__name__ for e in events]
    assert kinds[0] == "RunStarted" and kinds[-1] == "RunCompleted"
    assert events[0].commit == "abc" and events[0].total == 2
    assert kinds.count("TaskStarted") == 3  # ok once, slow twice
    finished = [e for e in events if isinstance(e, TaskFinished)]
    assert [(e.name, e.result.status, e.result.final) for e in finished] == [
        ("ok", "passed", True),
        ("slow", "timeout", False),
        ("slow", "timeout", True),
    ]
    done = events[-1].run
    assert done.commit == "abc" and done.status.errored == 1


async def test_worker_agent_publishes_attempts() -> None:
    queue = InMemoryQueue()
    bus = EventBus()
    events: list[Any] = []
    bus.subscribe(TaskStarted, events.append)
    bus.subscribe(TaskFinished, events.append)
    store = InMemoryRunStore()
    tracker = RunTracker(queue, store, block_ms=20)
    suite = Suite.model_validate(
        {"name": "w", "tasks": [{"plugin": "shell", "params": {"command": ["true"]}}]}
    )
    run = await tracker.submit(suite)
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w9", block_ms=20, events=bus)
    task = asyncio.create_task(agent.run())
    try:
        async with asyncio.timeout(5):
            while len(events) < 2:  # noqa: ASYNC110 - polling is fine in tests
                await asyncio.sleep(0.01)
    finally:
        agent.stop()
        await task
        await tracker.stop()
    started, finished = events
    assert isinstance(started, TaskStarted) and started.worker_id == "w9"
    assert isinstance(finished, TaskFinished) and finished.result.run_id == run.run_id


async def test_run_tracker_publishes_run_lifecycle_once() -> None:
    queue = InMemoryQueue()
    bus = EventBus()
    events: list[Any] = []
    record(bus, events, RunStarted, TaskFinished, RunCompleted)
    tracker = RunTracker(queue, InMemoryRunStore(), block_ms=20, events=bus)
    suite = Suite.model_validate(
        {
            "name": "life",
            "tasks": [
                {"plugin": "shell", "name": "t", "params": {"command": ["true"]}, "repeat": 2}
            ],
        }
    )
    run = await tracker.submit(suite, commit="c0ffee")
    agent = WorkerAgent(queue, FakeExecutor(), worker_id="w1", block_ms=20)
    task = asyncio.create_task(agent.run())
    try:
        async with asyncio.timeout(5):
            while not any(isinstance(e, RunCompleted) for e in events):  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)  # nothing more arrives
    finally:
        agent.stop()
        await task
        await tracker.stop()

    kinds = [type(e).__name__ for e in events]
    assert kinds == ["RunStarted", "TaskFinished", "TaskFinished", "RunCompleted"]
    started, *_, completed = events
    assert started.run_id == run.run_id and started.commit == "c0ffee" and started.total == 2
    assert {e.name for e in events if isinstance(e, TaskFinished)} == {"t[1]", "t[2]"}
    assert completed.run.status.state == "completed" and completed.run.commit == "c0ffee"
    assert type(completed.run) is RunView  # not the internal record
