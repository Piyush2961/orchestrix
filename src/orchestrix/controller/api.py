"""FastAPI controller: accepts suites, plans and enqueues them, and reports run progress.

Routes::

    GET  /health                 liveness + whether the queue answers (for Docker healthchecks)
    POST /runs                   submit a suite -> 201 {run_id, total, warnings}
    GET  /runs                   recent runs, newest first
    GET  /runs/{run_id}          a run's status and per-task progress
    GET  /runs/{run_id}/report.html | junit.xml | summary.md   the run as a report
    POST /runs/{run_id}/cancel   skip the run's remaining tasks
    GET  /workers                workers with a live heartbeat

    from long-term storage (503 if that store isn't configured):
    GET  /runs/{run_id}/attempts             every attempt, raw (Mongo)
    GET  /runs/{run_id}/tasks/{task}/log     an attempt's output (Mongo); task id or name
    GET  /history/runs                       runs, newest first (SQL)
    GET  /history/tasks?suite=&name=         one task across runs (SQL)
    GET  /history/flaky                      tasks that both passed and failed recently (SQL)
    GET  /history/benchmarks?model=          latency trend of a model (SQL)

Start it with ``orx controller`` (uvicorn). The app keeps no state of its own beyond the
runs it is following: run records live in the store, so a restarted controller picks up
where it left off.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, PlainTextResponse, Response
from redis.asyncio import Redis

from orchestrix import __version__
from orchestrix.config import Settings
from orchestrix.controller.run_tracker import InvalidTransitionError, RunTracker
from orchestrix.controller.schemas import (
    AttemptRecord,
    BenchmarkPoint,
    FlakyTask,
    Health,
    RunAccepted,
    RunHistory,
    RunSummary,
    RunView,
    SubmitRun,
    TaskHistory,
    WorkersView,
)
from orchestrix.controller.store import RedisRunStore, RunStore
from orchestrix.events import EventBus
from orchestrix.models import Suite
from orchestrix.plugins.registry import PluginRegistry
from orchestrix.queue.base import TaskQueue
from orchestrix.queue.redis_streams import RedisStreamsQueue
from orchestrix.reporters import GitHubReporter, ReporterError, html, junit, markdown
from orchestrix.storage import MongoStorage, SqlStorage, Storage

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


async def stored[T](query: Awaitable[T]) -> T:
    """Await a storage query; a database that is down is a 503, not a 500."""
    try:
        return await query
    except Exception as exc:
        log.exception("storage query failed")
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"storage unavailable: {exc}"
        ) from exc


def create_app(
    settings: Settings | None = None,
    *,
    queue: TaskQueue | None = None,
    store: RunStore | None = None,
    registry: PluginRegistry | None = None,
    storage: Storage | None = None,
    events: EventBus | None = None,
) -> FastAPI:
    """Build the app. Tests inject an in-memory queue/store; by default both use Redis, and
    long-term storage comes from ``ORX_SQL_URL`` / ``ORX_MONGO_URL``.

    Run events go to ``events``; with ``ORX_GITHUB_TOKEN`` and ``ORX_GITHUB_REPO`` set, the
    controller also posts a GitHub commit status for every run that has a commit.
    """
    settings = settings or Settings()
    registry = registry or PluginRegistry.from_entry_points(extra=settings.extra_plugins)
    bus = events or EventBus()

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
        stores = storage if storage is not None else Storage.from_settings(settings)
        if stores.sql is not None and stores.sql.auto_migrate:
            try:
                await stores.sql.migrate()
            except Exception as exc:  # retried on first use; keep serving meanwhile
                log.error("could not migrate the SQL database (will retry): %s", exc)
        github = _github_reporter(settings)
        detach = github.attach(bus) if github else None
        tracker = RunTracker(q, s, sinks=stores.sinks, events=bus)
        app.state.queue = q
        app.state.tracker = tracker
        app.state.storage = stores
        try:
            await tracker.start()
        except Exception:
            # Still serve /health (reporting the outage) rather than refusing to boot.
            log.exception("could not resume unfinished runs")
        try:
            yield
        finally:
            await tracker.stop()
            if github is not None and detach is not None:
                detach()
                github.close()
            if storage is None:
                await stores.close()
            if owned is not None:
                await owned.aclose()

    app = FastAPI(title="Orchestrix controller", version=__version__, lifespan=lifespan)

    def tracker_of(request: Request) -> RunTracker:
        tracker: RunTracker = request.app.state.tracker
        return tracker

    def storage_of(request: Request) -> Storage:
        stores: Storage = request.app.state.storage
        return stores

    def sql_of(request: Request) -> SqlStorage:
        if (sql := storage_of(request).sql) is None:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="SQL storage is not configured (set ORX_SQL_URL on the controller)",
            )
        return sql

    def mongo_of(request: Request) -> MongoStorage:
        if (mongo := storage_of(request).mongo) is None:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Mongo storage is not configured (set ORX_MONGO_URL on the controller)",
            )
        return mongo

    @app.get("/health", response_model=Health)
    async def health(request: Request) -> Health:
        tracker = tracker_of(request)
        try:
            await tracker.queue.live_workers()
            ok = True
        except Exception:
            ok = False
        stores = await storage_of(request).health()
        return Health(
            status="ok" if ok and all(stores.values()) else "degraded",
            queue=ok,
            active_runs=tracker.active_runs,
            storage=stores,
        )

    @app.post("/runs", response_model=RunAccepted, status_code=status.HTTP_201_CREATED)
    async def submit(body: SubmitRun, request: Request) -> RunAccepted:
        errors, warnings = check_suite(body.suite, registry)
        if errors:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, detail=errors)
        try:
            run = await tracker_of(request).submit(body.suite, commit=body.commit)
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

    async def view_of(run_id: str, request: Request) -> RunView:
        record: RunView | None = await tracker_of(request).get(run_id)
        if record is None and (sql := storage_of(request).sql) is not None:
            record = await stored(sql.run_view(run_id))  # expired from Redis; still in SQL
        if record is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"no run {run_id}")
        return record

    @app.get("/runs/{run_id}", response_model=RunView)
    async def get_run(run_id: str, request: Request) -> RunView:
        return await view_of(run_id, request)

    @app.get("/runs/{run_id}/report.html", response_class=HTMLResponse)
    async def html_report(run_id: str, request: Request) -> str:
        return html.render(await view_of(run_id, request))

    @app.get("/runs/{run_id}/junit.xml")
    async def junit_report(run_id: str, request: Request) -> Response:
        return Response(junit.render(await view_of(run_id, request)), media_type="application/xml")

    @app.get("/runs/{run_id}/summary.md", response_class=PlainTextResponse)
    async def markdown_report(run_id: str, request: Request) -> str:
        return markdown.render(await view_of(run_id, request))

    @app.get("/runs/{run_id}/attempts", response_model=list[AttemptRecord])
    async def attempts(
        run_id: str, request: Request, task_id: str | None = None
    ) -> list[AttemptRecord]:
        return await stored(mongo_of(request).attempts(run_id, task_id=task_id))

    @app.get("/runs/{run_id}/tasks/{task}/log", response_class=PlainTextResponse)
    async def task_log(
        run_id: str, task: str, request: Request, attempt: Annotated[int | None, Query(ge=0)] = None
    ) -> str:
        text = await stored(mongo_of(request).log(run_id, task, attempt=attempt))
        if text is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, detail=f"no stored output for {task} in run {run_id}"
            )
        return text

    @app.get("/history/runs", response_model=list[RunHistory])
    async def history_runs(
        request: Request,
        suite: str | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 20,
    ) -> list[RunHistory]:
        return await stored(sql_of(request).recent_runs(suite=suite, limit=limit))

    @app.get("/history/tasks", response_model=list[TaskHistory])
    async def history_tasks(
        request: Request,
        suite: str,
        name: str,
        limit: Annotated[int, Query(ge=1, le=500)] = 20,
    ) -> list[TaskHistory]:
        return await stored(sql_of(request).task_history(suite, name, limit=limit))

    @app.get("/history/flaky", response_model=list[FlakyTask])
    async def history_flaky(
        request: Request,
        suite: str | None = None,
        window: Annotated[int, Query(ge=2, le=500)] = 20,
    ) -> list[FlakyTask]:
        return await stored(sql_of(request).flaky(suite=suite, window=window))

    @app.get("/history/benchmarks", response_model=list[BenchmarkPoint])
    async def history_benchmarks(
        request: Request,
        model: str,
        provider: str | None = None,
        batch_size: Annotated[int | None, Query(ge=1)] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 30,
    ) -> list[BenchmarkPoint]:
        return await stored(
            sql_of(request).benchmark_trend(
                model, provider=provider, batch_size=batch_size, limit=limit
            )
        )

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


def _github_reporter(settings: Settings) -> GitHubReporter | None:
    """The controller's own GitHub reporter, if ``ORX_GITHUB_TOKEN`` and ``_REPO`` are set."""
    if not (settings.github_token and settings.github_repo):
        return None
    target = None
    if settings.public_url:
        target = settings.public_url.rstrip("/") + "/runs/{run_id}/report.html"
    try:
        return GitHubReporter(
            settings.github_token,
            settings.github_repo,
            target_url=target,
            api_url=settings.github_api_url,
        )
    except ReporterError as exc:
        log.error("GitHub reporting disabled: %s", exc)
        return None
