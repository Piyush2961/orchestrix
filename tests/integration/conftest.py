"""Integration fixtures: a real Redis, from ``ORX_TEST_REDIS_URL`` or a testcontainers container.

Every test gets its own key prefix, so tests never see each other's streams and can share one
Redis. If neither an explicit URL nor Docker is available, integration tests are skipped.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path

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


@pytest.fixture
def worker_env(redis_url: str, prefix: str) -> dict[str, str]:
    return {
        **os.environ,
        "ORX_REDIS_URL": redis_url,
        "ORX_REDIS_PREFIX": prefix,
        **FAST_WORKER_ENV,
    }


@pytest.fixture
def spawn_worker(
    worker_env: dict[str, str],
) -> Iterator[Callable[[str], subprocess.Popen[bytes]]]:
    """Start ``python -m orchestrix worker --id <id>``; all are stopped at teardown."""
    procs: list[subprocess.Popen[bytes]] = []

    def spawn(worker_id: str) -> subprocess.Popen[bytes]:
        p = subprocess.Popen(
            [sys.executable, "-m", "orchestrix", "worker", "--id", worker_id],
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
