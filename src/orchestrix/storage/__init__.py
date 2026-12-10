"""Long-term result storage: MongoDB for raw attempts and logs, SQL for summaries and history.

The controller writes every run through :class:`Storage` as it follows the run's results
stream (see ``controller/run_tracker.py``); each store is optional and switched on by its
URL setting (``ORX_SQL_URL``, ``ORX_MONGO_URL``).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from orchestrix.config import Settings
from orchestrix.storage.base import ResultSink
from orchestrix.storage.mongo import MongoStorage
from orchestrix.storage.sql import SqlStorage

log = logging.getLogger(__name__)

__all__ = ["MongoStorage", "ResultSink", "SqlStorage", "Storage"]


@dataclass
class Storage:
    sql: SqlStorage | None = None
    mongo: MongoStorage | None = None

    @classmethod
    def from_settings(cls, settings: Settings) -> Storage:
        """Connect lazily: nothing here talks to a database yet, so a store that is down
        doesn't stop the controller from starting (writes are retried until it is back)."""
        return cls(
            sql=SqlStorage(settings.sql_url, auto_migrate=settings.sql_auto_migrate)
            if settings.sql_url
            else None,
            mongo=MongoStorage(settings.mongo_url, settings.mongo_db)
            if settings.mongo_url
            else None,
        )

    @property
    def sinks(self) -> list[ResultSink]:
        return [s for s in (self.sql, self.mongo) if s is not None]

    async def health(self) -> dict[str, bool]:
        return {s.name: await s.ping() for s in self.sinks}

    async def close(self) -> None:
        for sink in self.sinks:
            try:
                await sink.close()
            except Exception:
                log.exception("closing %s storage failed", sink.name)
