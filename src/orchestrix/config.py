"""Runtime configuration, loaded from environment variables (prefix ``ORX_``)."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ORX_", env_file=".env", extra="ignore")

    # Queue
    redis_url: str = "redis://localhost:6379/0"
    stream_prefix: str = "orx:tasks"
    consumer_group: str = "orx-workers"

    # Storage
    mongo_url: str = "mongodb://localhost:27017"
    mongo_db: str = "orchestrix"
    sql_url: str = "sqlite:///./orchestrix.db"

    # Controller
    controller_url: str = "http://localhost:8000"

    # Worker behaviour
    heartbeat_interval_s: float = Field(default=5.0, gt=0)
    heartbeat_ttl_s: int = Field(default=15, gt=0)
    reclaim_grace_s: int = Field(default=30, ge=0)
    retry_base_s: float = Field(default=1.0, ge=0)

    # Reporting
    reports_dir: str = "reports"


@lru_cache
def get_settings() -> Settings:
    """Return a process-wide cached Settings instance."""
    return Settings()
