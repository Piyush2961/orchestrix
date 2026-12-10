"""Distributed worker: queue consumer + isolated task executor."""

from orchestrix.worker.agent import WorkerAgent, default_worker_id
from orchestrix.worker.executor import SubprocessExecutor

__all__ = ["SubprocessExecutor", "WorkerAgent", "default_worker_id"]
