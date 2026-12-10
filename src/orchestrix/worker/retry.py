"""Retry policy: which results get another attempt, and how long to wait before it.

Only infrastructure-looking outcomes (``error``, ``timeout``) are retried; a ``failed`` test is
a real answer and retrying it would just hide flakiness. The wait grows exponentially
(``base * 2**attempt``), is capped, and gets random jitter so a burst of failures doesn't come
back as a synchronised burst of retries.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from orchestrix.models import TaskResult, TaskSpec


@dataclass(frozen=True)
class RetryPolicy:
    base_s: float = 1.0
    max_delay_s: float = 60.0
    jitter: float = 0.2  # up to +20% of the delay, added at random
    rng: random.Random = field(default_factory=random.Random, compare=False, repr=False)

    def __post_init__(self) -> None:
        if self.base_s < 0 or self.max_delay_s < 0 or self.jitter < 0:
            raise ValueError("retry delays and jitter must be >= 0")

    def should_retry(self, spec: TaskSpec, result: TaskResult) -> bool:
        return result.is_retryable and spec.can_retry()

    def delay(self, attempt: int) -> float:
        """Seconds to wait before re-running a task whose attempt number ``attempt`` failed."""
        backoff = min(self.max_delay_s, self.base_s * 2.0 ** min(attempt, 32))
        return backoff + self.rng.uniform(0, backoff * self.jitter)

    @classmethod
    def none(cls) -> RetryPolicy:
        """Retry immediately (for tests and ``--local`` runs that just want the attempts)."""
        return cls(base_s=0, max_delay_s=0, jitter=0)
