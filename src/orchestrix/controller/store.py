"""Where the controller keeps run records, so runs survive a controller restart.

Long-term results live in Mongo/SQL (``orchestrix.storage``); this store only holds what the
controller needs to answer ``orx status`` and to resume following unfinished runs. Records
expire with the run's results stream.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable
from typing import Any

from redis.asyncio import Redis

from orchestrix.controller.schemas import RunRecord


def _is_active(record: RunRecord) -> bool:
    """Still has tasks without a final result (cancelled runs wait for their skips too), or
    results not yet written to long-term storage."""
    return record.needs_following


class RunStore(ABC):
    @abstractmethod
    async def save(self, record: RunRecord) -> None: ...

    @abstractmethod
    async def get(self, run_id: str) -> RunRecord | None: ...

    @abstractmethod
    async def recent(self, limit: int = 20) -> list[RunRecord]:
        """Newest first."""

    @abstractmethod
    async def active(self) -> list[RunRecord]:
        """Runs that still have unsettled tasks or unstored results."""


class InMemoryRunStore(RunStore):
    def __init__(self) -> None:
        self.records: dict[str, str] = {}  # stored as JSON, like the real thing

    async def save(self, record: RunRecord) -> None:
        self.records[record.run_id] = record.model_dump_json()

    async def get(self, run_id: str) -> RunRecord | None:
        raw = self.records.get(run_id)
        return RunRecord.model_validate_json(raw) if raw else None

    async def recent(self, limit: int = 20) -> list[RunRecord]:
        # Newest first; reversed insertion order breaks ties (Windows' clock ticks every ~16 ms).
        runs = [RunRecord.model_validate_json(raw) for raw in reversed(self.records.values())]
        runs.sort(key=lambda r: r.status.created_at, reverse=True)
        return runs[:limit]

    async def active(self) -> list[RunRecord]:
        runs = [RunRecord.model_validate_json(raw) for raw in self.records.values()]
        return [r for r in runs if _is_active(r)]


async def _r(value: Awaitable[Any] | Any) -> Any:
    return await value if isinstance(value, Awaitable) else value


class RedisRunStore(RunStore):
    """``<prefix>:run:<id>`` (JSON, expires with the results), ``<prefix>:runs`` (zset by
    creation time) and ``<prefix>:runs:active`` (set of runs to resume after a restart)."""

    def __init__(self, redis: Redis, *, prefix: str = "orx", ttl_s: int = 7 * 24 * 3600) -> None:
        self.redis = redis
        self.prefix = prefix
        self.ttl_s = ttl_s

    def key(self, run_id: str) -> str:
        return f"{self.prefix}:run:{run_id}"

    @property
    def index_key(self) -> str:
        return f"{self.prefix}:runs"

    @property
    def active_key(self) -> str:
        return f"{self.prefix}:runs:active"

    async def save(self, record: RunRecord) -> None:
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.set(self.key(record.run_id), record.model_dump_json(), ex=self.ttl_s)
            pipe.zadd(self.index_key, {record.run_id: record.status.created_at.timestamp()})
            if _is_active(record):
                pipe.sadd(self.active_key, record.run_id)
            else:
                pipe.srem(self.active_key, record.run_id)
            await pipe.execute()

    async def get(self, run_id: str) -> RunRecord | None:
        raw = await _r(self.redis.get(self.key(run_id)))
        return RunRecord.model_validate_json(raw) if raw else None

    async def recent(self, limit: int = 20) -> list[RunRecord]:
        ids: list[str] = await _r(self.redis.zrevrange(self.index_key, 0, max(0, limit - 1)))
        return await self._load(ids, index=self.index_key)

    async def active(self) -> list[RunRecord]:
        ids: list[str] = sorted(await _r(self.redis.smembers(self.active_key)))
        return await self._load(ids, index=self.active_key)

    async def _load(self, ids: list[str], *, index: str) -> list[RunRecord]:
        if not ids:
            return []
        raws: list[str | None] = await _r(self.redis.mget([self.key(i) for i in ids]))
        records = [RunRecord.model_validate_json(raw) for raw in raws if raw]
        if expired := [i for i, raw in zip(ids, raws, strict=True) if not raw]:
            if index == self.index_key:
                await _r(self.redis.zrem(index, *expired))
            else:
                await _r(self.redis.srem(index, *expired))
        return records
