from __future__ import annotations

import random

import pytest

from orchestrix.models import TaskResult, TaskSpec
from orchestrix.worker.retry import RetryPolicy


def result(spec: TaskSpec, status: str) -> TaskResult:
    return TaskResult.for_spec(spec, status=status, worker_id="w")  # type: ignore[arg-type]


class TestDelay:
    def test_exponential_without_jitter(self) -> None:
        p = RetryPolicy(base_s=1.0, max_delay_s=100, jitter=0)
        assert [p.delay(a) for a in range(5)] == [1, 2, 4, 8, 16]

    def test_capped(self) -> None:
        p = RetryPolicy(base_s=1.0, max_delay_s=5, jitter=0)
        assert p.delay(10) == 5
        assert p.delay(10_000) == 5  # no overflow on silly attempt numbers

    def test_jitter_stays_within_bounds_and_varies(self) -> None:
        p = RetryPolicy(base_s=2.0, max_delay_s=100, jitter=0.5, rng=random.Random(42))
        delays = [p.delay(1) for _ in range(200)]
        assert all(4.0 <= d <= 6.0 for d in delays)
        assert len(set(delays)) > 100

    def test_seeded_rng_is_reproducible(self) -> None:
        a = RetryPolicy(rng=random.Random(7))
        b = RetryPolicy(rng=random.Random(7))
        assert [a.delay(i) for i in range(5)] == [b.delay(i) for i in range(5)]

    def test_none_is_immediate(self) -> None:
        assert RetryPolicy.none().delay(3) == 0

    @pytest.mark.parametrize("kw", [{"base_s": -1}, {"max_delay_s": -1}, {"jitter": -0.1}])
    def test_rejects_negative(self, kw: dict[str, float]) -> None:
        with pytest.raises(ValueError):
            RetryPolicy(**kw)  # type: ignore[arg-type]


class TestShouldRetry:
    p = RetryPolicy.none()

    @pytest.mark.parametrize("status", ["error", "timeout"])
    def test_infrastructure_problems_are_retried(self, status: str) -> None:
        s = TaskSpec(run_id="r", plugin="shell", max_retries=2)
        assert self.p.should_retry(s, result(s, status))

    @pytest.mark.parametrize("status", ["passed", "failed", "skipped"])
    def test_real_answers_are_not(self, status: str) -> None:
        s = TaskSpec(run_id="r", plugin="shell", max_retries=2)
        assert not self.p.should_retry(s, result(s, status))

    def test_until_attempts_run_out(self) -> None:
        s = TaskSpec(run_id="r", plugin="shell", max_retries=2)
        assert self.p.should_retry(s.next_attempt(), result(s, "error"))
        last = s.next_attempt().next_attempt()
        assert not self.p.should_retry(last, result(last, "error"))
