"""Redis Streams implementation of :class:`TaskQueue`.

Keys (``prefix`` defaults to ``orx``)::

    orx:tasks              untagged tasks, consumer group ``orx-workers``
    orx:tasks:<tag>        tasks routed to workers started with ``--tag <tag>``
    orx:results:<run_id>   one entry per finished attempt (read with plain XREAD, no group)
    orx:dead               messages that could not be parsed (dead letters)

Each task stream has one consumer group, so a message goes to exactly one worker. A delivered
message sits in the group's Pending Entries List until XACK; Phase 4's reaper reclaims the
ones whose worker died (``XAUTOCLAIM``).
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Sequence
from typing import Any, cast

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue

FIELD = "spec"  # stream entry field holding the JSON payload


async def _r(value: Awaitable[Any] | Any) -> Any:
    """Await a redis-py command. Its stubs say ``Awaitable | Any``, which strict mypy rejects."""
    return await cast(Awaitable[Any], value)


class RedisStreamsQueue(TaskQueue):
    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str = "orx",
        group: str = "orx-workers",
        results_ttl_s: int = 7 * 24 * 3600,
    ) -> None:
        self.redis = redis
        self.prefix = prefix
        self.group = group
        self.results_ttl_s = results_ttl_s

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> RedisStreamsQueue:
        return cls(Redis.from_url(url, decode_responses=True), **kwargs)

    # -- key naming ---------------------------------------------------------------------------

    def task_stream(self, tag: str | None = None) -> str:
        return f"{self.prefix}:tasks:{tag}" if tag else f"{self.prefix}:tasks"

    def results_stream(self, run_id: str) -> str:
        return f"{self.prefix}:results:{run_id}"

    @property
    def dead_stream(self) -> str:
        return f"{self.prefix}:dead"

    def _streams(self, tags: Sequence[str]) -> list[str]:
        return [self.task_stream(), *(self.task_stream(t) for t in tags)]

    # -- TaskQueue ------------------------------------------------------------------------------

    async def setup(self, tags: Sequence[str] = ()) -> None:
        for stream in self._streams(tags):
            try:
                # id="0": a new group also sees tasks enqueued before any worker started.
                await _r(self.redis.xgroup_create(stream, self.group, id="0", mkstream=True))
            except ResponseError as exc:
                if "BUSYGROUP" not in str(exc):
                    raise

    async def enqueue(self, spec: TaskSpec, *, tag: str | None = None) -> str:
        stream = self.task_stream(tag)
        await self.setup([tag] if tag else [])  # make sure a group exists before the first XADD
        return str(await _r(self.redis.xadd(stream, {FIELD: spec.model_dump_json()})))

    async def receive(
        self, consumer: str, tags: Sequence[str] = (), *, count: int = 1, block_ms: int = 5000
    ) -> list[Delivery]:
        streams: dict[Any, Any] = dict.fromkeys(self._streams(tags), ">")  # stubs: invariant
        reply = await _r(
            self.redis.xreadgroup(
                self.group, consumer, streams=streams, count=count, block=block_ms
            )
        )
        deliveries: list[Delivery] = []
        for stream, entries in reply or []:
            for message_id, fields in entries:
                payload = fields.get(FIELD, "")
                try:
                    spec = TaskSpec.model_validate_json(payload)
                except ValidationError as exc:
                    await self._dead_letter(stream, message_id, payload, str(exc))
                    continue
                deliveries.append(Delivery(stream=stream, message_id=message_id, spec=spec))
        return deliveries[:count]

    async def ack(self, delivery: Delivery) -> None:
        await _r(self.redis.xack(delivery.stream, self.group, delivery.message_id))

    async def publish_result(self, result: TaskResult) -> None:
        key = self.results_stream(result.run_id)
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.xadd(key, {"result": result.model_dump_json()})
            pipe.expire(key, self.results_ttl_s)
            await pipe.execute()

    async def read_results(
        self, run_id: str, cursor: str = "0", *, block_ms: int = 1000
    ) -> tuple[list[TaskResult], str]:
        reply = await _r(self.redis.xread({self.results_stream(run_id): cursor}, block=block_ms))
        results: list[TaskResult] = []
        for _stream, entries in reply or []:
            for message_id, fields in entries:
                cursor = message_id
                results.append(TaskResult.model_validate_json(fields["result"]))
        return results, cursor

    async def pending_count(self, tags: Sequence[str] = ()) -> int:
        total = 0
        for stream in self._streams(tags):
            try:
                info = await _r(self.redis.xpending(stream, self.group))
            except ResponseError:  # stream or group does not exist yet
                continue
            total += int(info["pending"])
        return total

    async def close(self) -> None:
        await self.redis.aclose()

    # -- helpers --------------------------------------------------------------------------------

    async def _dead_letter(self, stream: str, message_id: str, payload: str, error: str) -> None:
        """Park an unparseable message so it is neither lost nor redelivered forever."""
        entry = {"stream": stream, "message_id": message_id, "payload": payload, "error": error}
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.xadd(self.dead_stream, {"entry": json.dumps(entry)})
            pipe.xack(stream, self.group, message_id)
            await pipe.execute()
