"""Redis Streams implementation of :class:`TaskQueue`.

Keys (``prefix`` defaults to ``orx``)::

    orx:tasks              untagged tasks, consumer group ``orx-workers``
    orx:tasks:<tag>        tasks routed to workers started with ``--tag <tag>``
    orx:results:<run_id>   one entry per finished attempt (read with plain XREAD, no group)
    orx:delayed            sorted set of retries waiting for their backoff, scored by due time
    orx:hb:<worker_id>     heartbeat, refreshed every few seconds with a TTL
    orx:dead               messages that were unparseable or kept killing workers
    orx:cancelled:<run_id> set while a run is cancelled (expires with its results)

Each task stream has one consumer group, so a message goes to exactly one worker. A delivered
message sits in the group's Pending Entries List (PEL) until XACK. The PEL's idle time doubles
as a lease: workers reset it for their in-flight messages on every heartbeat (``XCLAIM ...
JUSTID``), so a message idle for longer than the reclaim grace period belongs to a dead worker
and is taken over with ``XAUTOCLAIM``.

Scheduling a retry and acking the failed attempt happen in one Lua script, as does moving due
retries back onto their stream, so a crash never loses or duplicates a retry. Both scripts use
the server's clock, so worker clocks don't need to agree. (They touch the task stream named in
the payload, so they assume a single Redis node, not Cluster.)
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Sequence
from datetime import UTC, datetime
from typing import Any, cast

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.queue.base import Delivery, TaskQueue

FIELD = "spec"  # stream entry field holding the JSON payload

_NOW = "local t = redis.call('TIME') local now = tonumber(t[1]) + tonumber(t[2]) / 1000000"

# KEYS: delayed zset, task stream. ARGV: group, message id, delay seconds, member.
_RETRY_LATER = f"""
{_NOW}
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[3]), ARGV[4])
return redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
"""

# KEYS: delayed zset. ARGV: limit, stream field. Members are {"stream": ..., "spec": ...}.
_PROMOTE = f"""
{_NOW}
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))
for _, m in ipairs(due) do
  local e = cjson.decode(m)
  redis.call('XADD', e.stream, '*', ARGV[2], e.spec)
  redis.call('ZREM', KEYS[1], m)
end
return #due
"""

# KEYS: the stream of each message. ARGV: group, consumer, then one message id per key.
# Resets the idle time of messages the consumer still owns; returns the ids it lost.
_RENEW = """
local group, me = ARGV[1], ARGV[2]
local lost = {}
for i, stream in ipairs(KEYS) do
  local id = ARGV[i + 2]
  local p = redis.call('XPENDING', stream, group, id, id, 1)
  if p[1] and p[1][2] == me then
    redis.call('XCLAIM', stream, group, me, 0, id, 'JUSTID')
  else
    table.insert(lost, id)
  end
end
return lost
"""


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
        self._retry_later = redis.register_script(_RETRY_LATER)
        self._promote = redis.register_script(_PROMOTE)
        self._renew = redis.register_script(_RENEW)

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

    @property
    def delayed_key(self) -> str:
        return f"{self.prefix}:delayed"

    def heartbeat_key(self, worker_id: str) -> str:
        return f"{self.prefix}:hb:{worker_id}"

    def cancelled_key(self, run_id: str) -> str:
        return f"{self.prefix}:cancelled:{run_id}"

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

    async def retry_later(self, delivery: Delivery, spec: TaskSpec, delay_s: float) -> None:
        member = json.dumps({"stream": delivery.stream, "spec": spec.model_dump_json()})
        await self._retry_later(
            keys=[self.delayed_key, delivery.stream],
            args=[self.group, delivery.message_id, max(0.0, delay_s), member],
        )

    async def promote_due(self, limit: int = 100) -> int:
        return int(await self._promote(keys=[self.delayed_key], args=[limit, FIELD]))

    async def renew(self, consumer: str, deliveries: Sequence[Delivery]) -> list[Delivery]:
        if not deliveries:
            return []
        lost = await self._renew(
            keys=[d.stream for d in deliveries],
            args=[self.group, consumer, *(d.message_id for d in deliveries)],
        )
        lost_ids = set(lost or [])
        return [d for d in deliveries if d.message_id in lost_ids]

    async def reclaim(
        self, consumer: str, tags: Sequence[str] = (), *, min_idle_s: float, count: int = 1
    ) -> list[Delivery]:
        claimed: list[Delivery] = []
        for stream in self._streams(tags):
            if len(claimed) >= count:
                break
            try:
                reply = await _r(
                    self.redis.xautoclaim(
                        stream,
                        self.group,
                        consumer,
                        min_idle_time=int(min_idle_s * 1000),
                        start_id="0-0",
                        count=count - len(claimed),
                    )
                )
            except ResponseError:  # stream or group does not exist yet
                continue
            # reply: [next start id, [(id, fields), ...], [ids deleted from the stream]]
            for message_id, fields in reply[1]:
                payload = (fields or {}).get(FIELD, "")
                try:
                    spec = TaskSpec.model_validate_json(payload)
                except ValidationError as exc:
                    await self._dead_letter(stream, message_id, payload, str(exc))
                    continue
                times = await _r(
                    self.redis.xpending_range(
                        stream, self.group, min=message_id, max=message_id, count=1
                    )
                )
                deliveries = int(times[0]["times_delivered"]) if times else 1
                claimed.append(Delivery(stream, message_id, spec, deliveries=deliveries))
        return claimed

    async def dead_letter(self, delivery: Delivery, reason: str) -> None:
        await self._dead_letter(
            delivery.stream, delivery.message_id, delivery.spec.model_dump_json(), reason
        )

    async def heartbeat(self, worker_id: str, ttl_s: float) -> None:
        now = datetime.now(UTC).isoformat()
        await _r(self.redis.set(self.heartbeat_key(worker_id), now, px=int(ttl_s * 1000)))

    async def clear_heartbeat(self, worker_id: str) -> None:
        await _r(self.redis.delete(self.heartbeat_key(worker_id)))

    async def live_workers(self) -> list[str]:
        start = len(self.heartbeat_key(""))
        keys = [k async for k in self.redis.scan_iter(match=self.heartbeat_key("*"))]
        return sorted(k[start:] for k in keys)

    async def publish_result(self, result: TaskResult) -> None:
        key = self.results_stream(result.run_id)
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.xadd(key, {"result": result.model_dump_json()})
            pipe.expire(key, self.results_ttl_s)
            await pipe.execute()

    async def read_results(
        self, run_id: str, cursor: str = "0", *, block_ms: int | None = 1000
    ) -> tuple[list[TaskResult], str]:
        reply = await _r(self.redis.xread({self.results_stream(run_id): cursor}, block=block_ms))
        results: list[TaskResult] = []
        for _stream, entries in reply or []:
            for message_id, fields in entries:
                cursor = message_id
                results.append(TaskResult.model_validate_json(fields["result"]))
        return results, cursor

    async def cancel_run(self, run_id: str) -> None:
        await _r(self.redis.set(self.cancelled_key(run_id), "1", ex=self.results_ttl_s))

    async def is_cancelled(self, run_id: str) -> bool:
        return bool(await _r(self.redis.exists(self.cancelled_key(run_id))))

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
        """Park a message so it is neither lost nor redelivered forever."""
        entry = {"stream": stream, "message_id": message_id, "payload": payload, "error": error}
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.xadd(self.dead_stream, {"entry": json.dumps(entry)})
            pipe.xack(stream, self.group, message_id)
            await pipe.execute()
