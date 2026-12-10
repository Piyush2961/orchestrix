"""FastAPI controller: accepts suites, plans and enqueues them, and reports run progress.

Routes::

    GET  /health                 liveness + whether the queue answers (for Docker healthchecks)
    POST /runs                   submit a suite -> 201 {run_id, total, warnings}
    GET  /runs                   recent runs, newest first
    GET  /runs/{run_id}          a run's status and per-task progress
    POST /runs/{run_id}/cancel   skip the run's remaining tasks
    GET  /workers                workers with a live heartbeat

Start it with ``orx controller`` (uvicorn). The app keeps no state of its own beyond the
runs it is following: run records live in the store, so a restarted controller picks up
where it left off.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request, status
from redis.asyncio import Redis

from orchestrix import __version__
from orchestrix.config import Settings
from orchestrix.controller.run_tracker import InvalidTransitionError, RunTracker
from orchestrix.controller.schemas import (
    Health,
    RunAccepted,
    RunSummary,
    RunView,
    SubmitRun,
    WorkersView,
)
from orchestrix.controller.store import RedisRunStore, RunStore
from orchestrix.models import Suite
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue.base import TaskQueue
from orchestrix.queue.redis_streams import RedisStreamsQueue

log = logging.getLogger(__name__)


def check_suite(suite: Suite, registry: PluginRegistry) -> tuple[list[str], list[str]]:
    """Validate params of plugins this controller knows. Returns (errors, warnings).

    A plugin the controller doesn't have installed is only a warning: it may exist on the
    workers that will run it (e.g. an ONNX plugin installed only on a Windows worker).
    """
    errors: list[str] = []
    warnings: list[str] = []
    for i, task in enumerate(suite.tasks, start=1):
        if task.plugin not in registry:
            warnings.append(
                f"task #{i}: plugin {task.plugin!r} is not installed on the controller; "
                "its params were not validated"
            )
        elif (msg := registry.validate_params(task.plugin, task.params)) is not None:
            errors.append(f"task #{i}: {msg}")
    return errors, warnings


def create_app(
    settings: Settings | None = None,
    *,
    queue: TaskQueue | None = None,
    store: RunStore | None = None,
    registry: PluginRegistry | None = None,
) -> FastAPI:
    """Build the app. Tests inject an in-memory queue/store; by default both use Redis."""
    settings = settings or Settings()
    registry = registry or PluginRegistry.from_entry_points(extra=settings.extra_plugins)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        owned: Redis | None = None
        q, s = queue, store
        if q is None or s is None:
            owned = Redis.from_url(settings.redis_url, decode_responses=True)
            q = q or RedisStreamsQueue(
                owned,
                prefix=settings.redis_prefix,
                group=settings.consumer_group,
                results_ttl_s=settings.results_ttl_s,
            )
            s = s or RedisRunStore(
                owned, prefix=settings.redis_prefix, ttl_s=settings.results_ttl_s
            )
        tracker = RunTracker(q, s)
        app.state.queue = q
        app.state.tracker = tracker
        try:
            await tracker.start()
        except Exception:
            # Still serve /health (reporting the outage) rather than refusing to boot.
            log.exception("could not resume unfinished runs")
        try:
            yield
        finally:
            await tracker.stop()
            if owned is not None:
                await owned.aclose()

    app = FastAPI(title="Orchestrix controller", version=__version__, lifespan=lifespan)

    def tracker_of(request: Request) -> RunTracker:
        tracker: RunTracker = request.app.state.tracker
        return tracker

    @app.get("/health", response_model=Health)
    async def health(request: Request) -> Health:
        tracker = tracker_of(request)
        try:
            await tracker.queue.live_workers()
            ok = True
        except Exception:
            ok = False
        return Health(status="ok" if ok else "degraded", queue=ok, active_runs=tracker.active_runs)

    @app.post("/runs", response_model=RunAccepted, status_code=status.HTTP_201_CREATED)
    async def submit(body: SubmitRun, request: Request) -> RunAccepted:
        errors, warnings = check_suite(body.suite, registry)
        if errors:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, detail=errors)
        try:
            run = await tracker_of(request).submit(body.suite)
        except Exception as exc:
            log.exception("could not enqueue %s", body.suite.name)
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"queue unavailable: {exc}"
            ) from exc
        return RunAccepted(run_id=run.run_id, total=run.status.total, warnings=warnings)

    @app.get("/runs", response_model=list[RunSummary])
    async def recent(
        request: Request, limit: Annotated[int, Query(ge=1, le=500)] = 20
    ) -> list[RunSummary]:
        return [RunSummary.of(r) for r in await tracker_of(request).recent(limit)]

    @app.get("/runs/{run_id}", response_model=RunView)
    async def get_run(run_id: str, request: Request) -> RunView:
        record = await tracker_of(request).get(run_id)
        if record is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"no run {run_id}")
        return record

    @app.post("/runs/{run_id}/cancel", response_model=RunView)
    async def cancel(run_id: str, request: Request) -> RunView:
        try:
            record = await tracker_of(request).cancel(run_id)
        except InvalidTransitionError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, detail=str(exc)) from exc
        if record is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"no run {run_id}")
        return record

    @app.get("/workers", response_model=WorkersView)
    async def workers(request: Request) -> WorkersView:
        return WorkersView(workers=await tracker_of(request).queue.live_workers())

    return app
