"""Integration fixtures: a real Redis, from ``ORX_TEST_REDIS_URL`` or a testcontainers container.

Every test gets its own key prefix, so tests never see each other's streams and can share one
Redis. If neither an explicit URL nor Docker is available, integration tests are skipped.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from redis.asyncio import Redis

from orchestrix.queue.redis_streams import RedisStreamsQueue


def _point_docker_at_colima() -> None:
    """docker-py only looks at DOCKER_HOST / /var/run/docker.sock; Colima uses its own socket."""
    colima = Path.home() / ".colima" / "default" / "docker.sock"
    if "DOCKER_HOST" not in os.environ and colima.exists():
        os.environ["DOCKER_HOST"] = f"unix://{colima}"
        os.environ.setdefault("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    if url := os.environ.get("ORX_TEST_REDIS_URL"):
        yield url
        return
    _point_docker_at_colima()
    try:
        from testcontainers.community.redis import RedisContainer

        container = RedisContainer("redis:7-alpine")
        container.start()
    except Exception as exc:
        pytest.skip(
            f"no Redis for integration tests (set ORX_TEST_REDIS_URL or start Docker): {exc}"
        )
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"
    finally:
        container.stop()


def _container_or_skip(what: str, start: Callable[[], Any]) -> Any:
    _point_docker_at_colima()
    try:
        return start()
    except Exception as exc:
        pytest.skip(
            f"no {what} for integration tests "
            f"(set ORX_TEST_{what.upper()}_URL or start Docker): {exc}"
        )


@pytest.fixture(scope="session")
def mongo_server() -> Iterator[str]:
    """A MongoDB URL: ``ORX_TEST_MONGO_URL`` or a ``mongo:7`` container."""
    if url := os.environ.get("ORX_TEST_MONGO_URL"):
        yield url
        return

    def start() -> Any:
        from testcontainers.community.mongodb import MongoDbContainer

        return MongoDbContainer("mongo:7").start()

    container = _container_or_skip("Mongo", start)
    try:
        yield container.get_connection_url()
    finally:
        container.stop()


@pytest.fixture
def mongo_db(mongo_server: str) -> Iterator[str]:
    """A database of this test's own, dropped afterwards."""
    from pymongo import MongoClient

    name = f"orxtest_{uuid.uuid4().hex[:10]}"
    yield name
    client: MongoClient[dict[str, Any]] = MongoClient(mongo_server)
    client.drop_database(name)
    client.close()


@pytest.fixture(scope="session")
def postgres_server() -> Iterator[str]:
    """A PostgreSQL URL: ``ORX_TEST_POSTGRES_URL`` or a ``postgres:16-alpine`` container."""
    if url := os.environ.get("ORX_TEST_POSTGRES_URL"):
        yield url
        return

    def start() -> Any:
        from testcontainers.community.postgres import PostgresContainer

        return PostgresContainer("postgres:16-alpine", driver=None).start()

    container = _container_or_skip("Postgres", start)
    try:
        yield container.get_connection_url()
    finally:
        container.stop()


@pytest.fixture
async def postgres_url(postgres_server: str) -> AsyncIterator[str]:
    """A fresh, empty database on the server, dropped after the test."""
    import asyncpg
    from sqlalchemy.engine import make_url

    server = make_url(postgres_server)
    name = f"orxtest_{uuid.uuid4().hex[:10]}"
    dsn = server.set(drivername="postgresql").render_as_string(hide_password=False)
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        yield server.set(database=name).render_as_string(hide_password=False)
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close()


@pytest.fixture
def prefix(redis_url: str) -> Iterator[str]:
    p = f"orxtest:{uuid.uuid4().hex[:10]}"
    yield p
    import redis as sync_redis

    client = sync_redis.Redis.from_url(redis_url)
    keys = list(client.scan_iter(f"{p}:*"))
    if keys:
        client.delete(*keys)
    client.close()


@pytest.fixture
async def queue(redis_url: str, prefix: str) -> AsyncIterator[RedisStreamsQueue]:
    q = RedisStreamsQueue(Redis.from_url(redis_url, decode_responses=True), prefix=prefix)
    yield q
    await q.close()


ROOT = Path(__file__).resolve().parents[2]

# Short liveness timings so chaos tests finish in seconds (production defaults are 5/15/30s).
FAST_WORKER_ENV = {
    "ORX_BLOCK_MS": "300",
    "ORX_KILL_GRACE_S": "1",
    "ORX_HEARTBEAT_INTERVAL_S": "0.3",
    "ORX_HEARTBEAT_TTL_S": "1",
    "ORX_RECLAIM_GRACE_S": "1.5",
    "ORX_RECLAIM_INTERVAL_S": "0.3",
    "ORX_RETRY_BASE_S": "0.2",
    "ORX_RETRY_POLL_S": "0.1",
}


def stop_process(p: subprocess.Popen[bytes], timeout: float = 15) -> int:
    """Graceful stop (SIGTERM; Ctrl+C semantics on Windows), then kill if it hangs."""
    if p.poll() is None:
        p.send_signal(signal.SIGINT if sys.platform == "win32" else signal.SIGTERM)
    try:
        return p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        return p.wait()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture
def controller_url() -> str:
    return f"http://127.0.0.1:{free_port()}"


@pytest.fixture
def worker_env(redis_url: str, prefix: str, controller_url: str, tmp_path: Path) -> dict[str, str]:
    """Environment for every orx subprocess (workers, controller, CLI) of one test.

    The controller stores runs in a SQLite file of the test's own (tests that need Mongo or
    Postgres set ``ORX_MONGO_URL`` / ``ORX_SQL_URL`` themselves).
    """
    return {
        **os.environ,
        "ORX_REDIS_URL": redis_url,
        "ORX_REDIS_PREFIX": prefix,
        "ORX_CONTROLLER_URL": controller_url,
        "ORX_SQL_URL": f"sqlite:///{tmp_path / 'orx.db'}",
        "ORX_MONGO_URL": "",
        "COLUMNS": "200",
        **FAST_WORKER_ENV,
    }


def wait_healthy(url: str, proc: subprocess.Popen[bytes], log: Path, limit_s: float = 20) -> None:
    deadline = time.monotonic() + limit_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise AssertionError("controller exited early:\n" + log.read_text(encoding="utf-8"))
        try:
            if httpx.get(f"{url}/health", timeout=1).status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(0.1)
    text = log.read_text(encoding="utf-8")
    raise AssertionError(f"controller not healthy after {limit_s}s:\n{text}")


@pytest.fixture
def spawn_controller(
    worker_env: dict[str, str], controller_url: str, tmp_path: Path
) -> Iterator[Callable[[], subprocess.Popen[bytes]]]:
    """Start ``orx controller`` on ``controller_url`` and wait until it answers /health.

    Output goes to ``tmp_path/controller-<n>.log`` (a pipe nobody reads could fill and block
    it). Every controller started is stopped at teardown.
    """
    procs: list[subprocess.Popen[bytes]] = []

    def spawn() -> subprocess.Popen[bytes]:
        log = tmp_path / f"controller-{len(procs)}.log"
        with log.open("wb") as out:
            p = subprocess.Popen(
                [sys.executable, "-m", "orchestrix", "controller"],
                cwd=ROOT,
                env=worker_env,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        procs.append(p)
        wait_healthy(controller_url, p, log)
        return p

    yield spawn
    for p in procs:
        stop_process(p)


@pytest.fixture
def controller(spawn_controller: Callable[[], subprocess.Popen[bytes]]) -> subprocess.Popen[bytes]:
    return spawn_controller()


@pytest.fixture
def spawn_worker(
    worker_env: dict[str, str],
) -> Iterator[Callable[..., subprocess.Popen[bytes]]]:
    """Start ``python -m orchestrix worker --id <id> [args]``; all are stopped at teardown."""
    procs: list[subprocess.Popen[bytes]] = []

    def spawn(worker_id: str, *args: str) -> subprocess.Popen[bytes]:
        p = subprocess.Popen(
            [sys.executable, "-m", "orchestrix", "worker", "--id", worker_id, *args],
            cwd=ROOT,
            env=worker_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        procs.append(p)
        return p

    yield spawn
    for p in procs:
        stop_process(p)
