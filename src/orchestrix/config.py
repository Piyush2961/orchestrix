"""Runtime configuration, loaded from environment variables (prefix ``ORX_``)."""

from __future__ import annotations

from functools import lru_cache
from typing import Self

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ORX_", env_file=".env", extra="ignore")

    # Queue
    redis_url: str = "redis://localhost:6379/0"
    redis_prefix: str = "orx"  # keys: <prefix>:tasks[:<tag>], <prefix>:results:<run_id>, ...
    consumer_group: str = "orx-workers"
    block_ms: int = Field(default=5000, gt=0)  # XREADGROUP BLOCK
    results_ttl_s: int = Field(default=7 * 24 * 3600, gt=0)

    # Storage (the controller writes runs here). Empty disables a store.
    # SQL: run/task summaries + history. sqlite:///file.db locally, postgresql://... for real.
    sql_url: str | None = "sqlite:///./orchestrix.db"
    sql_auto_migrate: bool = True  # controller applies Alembic migrations at start-up
    # Mongo: every attempt's raw result and output, e.g. mongodb://localhost:27017
    mongo_url: str | None = None
    mongo_db: str = "orchestrix"

    # Controller
    controller_url: str = "http://localhost:8000"

    # Worker behaviour
    worker_concurrency: int = Field(default=1, ge=1)
    kill_grace_s: float = Field(default=2.0, ge=0)  # backstop after a task's timeout_s
    shutdown_timeout_s: float = Field(default=30.0, ge=0)  # drain time on SIGTERM

    # Liveness: every heartbeat_interval_s a worker refreshes orx:hb:<id> (TTL heartbeat_ttl_s)
    # and renews the leases on its in-flight messages. A message whose lease has not been
    # renewed for reclaim_grace_s belongs to a dead worker and is reclaimed (XAUTOCLAIM).
    heartbeat_interval_s: float = Field(default=5.0, gt=0)
    heartbeat_ttl_s: float = Field(default=15.0, gt=0)
    reclaim_grace_s: float = Field(default=30.0, gt=0)
    reclaim_interval_s: float = Field(default=5.0, gt=0)
    max_deliveries: int = Field(default=3, ge=1)  # runs of one attempt before it's dead-lettered

    # Retries (error/timeout only): wait min(max, base * 2**attempt) plus up to jitter * that.
    retry_base_s: float = Field(default=1.0, ge=0)
    retry_max_delay_s: float = Field(default=60.0, ge=0)
    retry_jitter: float = Field(default=0.2, ge=0)
    retry_poll_s: float = Field(default=0.5, gt=0)  # how often due retries are re-enqueued

    # Plugins
    # Extra plugin classes as "module:Class", for plugins not packaged with an entry point.
    extra_plugins: list[str] = []

    # Reporting
    reports_dir: str = "reports"
    # The controller's address as browsers see it; links (e.g. from GitHub statuses) to
    # <public_url>/runs/<id>/report.html. Defaults to nothing (no link).
    public_url: str | None = None
    # With both set, the controller posts a GitHub commit status for each run with a commit.
    # (``orx run --github`` does the same from the client side, e.g. in GitHub Actions.)
    github_token: str | None = None
    github_repo: str | None = None  # owner/name
    github_api_url: str = "https://api.github.com"

    @field_validator("sql_url", "mongo_url", mode="before")
    @classmethod
    def _empty_is_none(cls, value: object) -> object:
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def _check_liveness(self) -> Self:
        if self.heartbeat_ttl_s <= self.heartbeat_interval_s:
            raise ValueError("heartbeat_ttl_s must be greater than heartbeat_interval_s")
        if self.reclaim_grace_s <= self.heartbeat_interval_s:
            raise ValueError(
                "reclaim_grace_s must be greater than heartbeat_interval_s, or live workers "
                "would have their tasks reclaimed between two lease renewals"
            )
        return self


@lru_cache
def get_settings() -> Settings:
    """Return a process-wide cached Settings instance."""
    return Settings()
