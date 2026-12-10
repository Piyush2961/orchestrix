"""Run Alembic migrations from code (``orx db upgrade``, and the controller at start-up).

The migration scripts ship inside the package (``storage/migrations``), so an installed
``orchestrix`` (e.g. in a Docker image) can migrate without the source tree. ``alembic.ini``
at the repository root points at the same directory for ``alembic revision --autogenerate``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


def alembic_config(url: str) -> Config:
    from orchestrix.storage.sql import async_url

    cfg = Config()
    cfg.set_main_option("script_location", str(MIGRATIONS_DIR))
    cfg.set_main_option("sqlalchemy.url", async_url(url).replace("%", "%%"))
    return cfg


def upgrade(url: str, revision: str = "head") -> None:
    command.upgrade(alembic_config(url), revision)


def downgrade(url: str, revision: str) -> None:
    command.downgrade(alembic_config(url), revision)


async def upgrade_async(url: str, revision: str = "head") -> None:
    """``upgrade`` from inside an event loop (Alembic's env.py runs its own loop)."""
    await asyncio.to_thread(upgrade, url, revision)


async def downgrade_async(url: str, revision: str) -> None:
    await asyncio.to_thread(downgrade, url, revision)


def head() -> str | None:
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(alembic_config("sqlite://")).get_current_head()


async def current(url: str) -> str | None:
    """The revision the database is at (None: not migrated yet)."""
    from orchestrix.storage.sql import async_url

    def rev(conn: Connection) -> str | None:
        return MigrationContext.configure(conn).get_current_revision()

    engine = create_async_engine(async_url(url), poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            return await conn.run_sync(rev)
    finally:
        await engine.dispose()
