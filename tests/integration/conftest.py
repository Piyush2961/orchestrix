"""Integration fixtures: a real Redis, from ``ORX_TEST_REDIS_URL`` or a testcontainers container.

Every test gets its own key prefix, so tests never see each other's streams and can share one
Redis. If neither an explicit URL nor Docker is available, integration tests are skipped.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Iterator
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
