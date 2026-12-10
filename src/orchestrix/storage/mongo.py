"""MongoDB storage: every attempt of every task, raw, plus its captured output.

Collections (database ``ORX_MONGO_DB``, default ``orchestrix``)::

    task_results  one document per (task_id, attempt): the full TaskResult (metrics, labels,
                  stdout_tail, error, ...) plus run context (suite, task name, plugin, tags,
                  commit). Indexed on {run_id, status}.
    task_logs     an attempt's output, split into chunks of LOG_CHUNK_CHARS characters
                  (``seq`` 0, 1, ...).

Mongo takes plugin-specific, schema-less output as it comes (a benchmark's percentile set,
a pytest run's counts); SQL keeps the structured summaries. Documents are keyed by
``<task_id>:<attempt>`` and written with ``$setOnInsert``, so re-writing a result (at-least-once
delivery, a controller restart) keeps the first copy and changes nothing.

Uses PyMongo's native asyncio client (``AsyncMongoClient``), the successor to Motor.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, UpdateOne

from orchestrix.controller.schemas import AttemptRecord, RunRecord
from orchestrix.models import TaskResult
from orchestrix.storage.base import ResultSink

LOG_CHUNK_CHARS = 256 * 1024

Doc = dict[str, Any]


def result_id(task_id: str, attempt: int) -> str:
    return f"{task_id}:{attempt}"


def result_document(run: RunRecord, result: TaskResult) -> Doc:
    """The ``task_results`` document for one attempt (``_id`` = ``<task_id>:<attempt>``)."""
    view = next((t for t in run.tasks if t.task_id == result.task_id), None)
    return {
        "_id": result_id(result.task_id, result.attempt),
        **result.model_dump(),
        "duration_ms": result.duration_ms,
        "suite": run.suite_name,
        "commit": run.commit,
        "name": view.name if view else "",
        "plugin": view.plugin if view else "",
        "tags": list(view.tags) if view else [],
    }


def log_documents(result: TaskResult) -> list[Doc]:
    text = result.stdout_tail
    chunks = [text[i : i + LOG_CHUNK_CHARS] for i in range(0, len(text), LOG_CHUNK_CHARS)]
    base = result_id(result.task_id, result.attempt)
    return [
        {
            "_id": f"{base}:{seq}",
            "run_id": result.run_id,
            "task_id": result.task_id,
            "attempt": result.attempt,
            "seq": seq,
            "text": chunk,
        }
        for seq, chunk in enumerate(chunks)
    ]


class MongoStorage(ResultSink):
    name = "mongo"

    def __init__(
        self,
        url: str,
        db: str = "orchestrix",
        *,
        server_selection_timeout_ms: int = 5000,
    ) -> None:
        self.client: AsyncMongoClient[Doc] = AsyncMongoClient(
            url, tz_aware=True, serverSelectionTimeoutMS=server_selection_timeout_ms
        )
        self.db = self.client[db]
        self.results = self.db["task_results"]
        self.logs = self.db["task_logs"]
        self._indexed = False

    async def ensure_indexes(self) -> None:
        if self._indexed:
            return
        await self.results.create_index([("run_id", ASCENDING), ("status", ASCENDING)])
        await self.results.create_index(
            [("run_id", ASCENDING), ("task_id", ASCENDING), ("attempt", ASCENDING)]
        )
        await self.results.create_index(
            [("suite", ASCENDING), ("name", ASCENDING), ("finished_at", DESCENDING)]
        )
        await self.logs.create_index(
            [("run_id", ASCENDING), ("task_id", ASCENDING), ("attempt", ASCENDING)]
        )
        self._indexed = True

    async def write(self, run: RunRecord, results: Sequence[TaskResult]) -> None:
        await self.ensure_indexes()
        if not results:
            return
        docs = [result_document(run, r) for r in results]
        await self.results.bulk_write(
            [UpdateOne({"_id": d["_id"]}, {"$setOnInsert": d}, upsert=True) for d in docs],
            ordered=False,
        )
        logs = [doc for r in results for doc in log_documents(r)]
        if logs:
            await self.logs.bulk_write(
                [UpdateOne({"_id": d["_id"]}, {"$setOnInsert": d}, upsert=True) for d in logs],
                ordered=False,
            )

    async def ping(self) -> bool:
        try:
            await self.client.admin.command("ping")
        except Exception:
            return False
        return True

    async def close(self) -> None:
        await self.client.close()

    # -- reads ----------------------------------------------------------------------------------

    async def attempts(self, run_id: str, *, task_id: str | None = None) -> list[AttemptRecord]:
        """Every stored attempt of a run (or of one task), by task name then attempt."""
        query: Doc = {"run_id": run_id}
        if task_id:
            query["task_id"] = task_id
        cursor = self.results.find(query).sort([("name", ASCENDING), ("attempt", ASCENDING)])
        return [AttemptRecord.model_validate(doc) async for doc in cursor]

    async def log(self, run_id: str, task: str, *, attempt: int | None = None) -> str | None:
        """The output of one attempt of ``task`` (a task id or name); the latest attempt if
        ``attempt`` is None. None if nothing is stored."""
        query: Doc = {"run_id": run_id, "$or": [{"task_id": task}, {"name": task}]}
        if attempt is not None:
            query["attempt"] = attempt
        found = await self.results.find_one(query, sort=[("attempt", DESCENDING)])
        if found is None:
            return None
        cursor = self.logs.find(
            {"run_id": run_id, "task_id": found["task_id"], "attempt": found["attempt"]}
        ).sort("seq", ASCENDING)
        return "".join([doc["text"] async for doc in cursor])
