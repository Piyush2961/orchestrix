from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from orchestrix.models import RunStatus, ShardingStrategy, Suite, TaskResult, TaskSpec

EXAMPLES = Path(__file__).resolve().parents[2] / "examples" / "suites"


def _result(status: str, **kw: object) -> TaskResult:
    now = datetime.now(UTC)
    return TaskResult.model_validate(
        {
            "task_id": "t1",
            "run_id": "r1",
            "status": status,
            "started_at": now,
            "finished_at": now + timedelta(milliseconds=250),
            "worker_id": "w1",
            **kw,
        }
    )


class TestTaskSpec:
    def test_defaults_and_unique_ids(self) -> None:
        a = TaskSpec(run_id="r", plugin="shell")
        b = TaskSpec(run_id="r", plugin="shell")
        assert a.task_id != b.task_id
        assert (a.timeout_s, a.max_retries, a.attempt) == (300, 2, 0)

    def test_retry_progression(self) -> None:
        spec = TaskSpec(run_id="r", plugin="shell", max_retries=1)
        assert spec.can_retry()
        nxt = spec.next_attempt()
        assert nxt.attempt == 1 and nxt.task_id == spec.task_id
        assert not nxt.can_retry()

    def test_json_round_trip(self) -> None:
        spec = TaskSpec(run_id="r", plugin="shell", params={"command": "echo hi"}, tags=["gpu"])
        assert TaskSpec.model_validate_json(spec.model_dump_json()) == spec

    @pytest.mark.parametrize("field,value", [("timeout_s", 0), ("max_retries", -1)])
    def test_rejects_invalid(self, field: str, value: int) -> None:
        with pytest.raises(ValidationError):
            TaskSpec.model_validate({"run_id": "r", "plugin": "shell", field: value})

    def test_rejects_unknown_fields(self) -> None:
        with pytest.raises(ValidationError):
            TaskSpec.model_validate({"run_id": "r", "plugin": "shell", "bogus": 1})


class TestTaskResult:
    def test_duration_and_retryable(self) -> None:
        r = _result("timeout")
        assert r.duration_ms == pytest.approx(250)
        assert r.is_retryable
        assert not _result("failed").is_retryable

    def test_finished_before_started_rejected(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError):
            _result("passed", started_at=now, finished_at=now - timedelta(seconds=1))

    def test_invalid_status_rejected(self) -> None:
        with pytest.raises(ValidationError):
            _result("exploded")


class TestRunStatus:
    def test_record_counts(self) -> None:
        status = RunStatus(run_id="r1", total=5)
        for s in ("passed", "passed", "failed", "timeout", "skipped"):
            status.record(_result(s))
        assert (status.passed, status.failed, status.errored, status.skipped) == (2, 1, 1, 1)
        assert status.done == 5
        assert not status.is_finished


class TestSuite:
    def test_defaults_applied_and_overridden(self) -> None:
        suite = Suite.model_validate(
            {
                "name": "s",
                "defaults": {"timeout_s": 60, "max_retries": 1, "tags": ["linux"]},
                "tasks": [
                    {"plugin": "shell", "params": {"command": "true"}},
                    {"plugin": "shell", "timeout_s": 5, "max_retries": 0, "tags": []},
                ],
            }
        )
        a, b = suite.to_task_specs("run-1")
        assert (a.timeout_s, a.max_retries, a.tags) == (60, 1, ["linux"])
        assert (b.timeout_s, b.max_retries, b.tags) == (5, 0, [])
        assert a.run_id == b.run_id == "run-1"

    def test_repeat_expands(self) -> None:
        suite = Suite.model_validate({"name": "s", "tasks": [{"plugin": "shell", "repeat": 20}]})
        specs = suite.to_task_specs("r")
        assert len(specs) == 20
        assert len({s.task_id for s in specs}) == 20

    def test_params_not_shared_between_specs(self) -> None:
        suite = Suite.model_validate(
            {"name": "s", "tasks": [{"plugin": "shell", "repeat": 2, "params": {"k": 1}}]}
        )
        a, b = suite.to_task_specs("r")
        a.params["k"] = 99
        assert b.params["k"] == 1

    def test_task_names_default_and_number_repeats(self) -> None:
        suite = Suite.model_validate(
            {
                "name": "s",
                "tasks": [
                    {"plugin": "shell"},
                    {"plugin": "shell", "name": "unit", "repeat": 2},
                    {"plugin": "pytest", "repeat": 2},
                ],
            }
        )
        names = [spec.name for spec in suite.to_task_specs("r")]
        assert names == ["shell-1", "unit[1]", "unit[2]", "pytest-3[1]", "pytest-3[2]"]

    def test_duplicate_task_names_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate task name 'a'"):
            Suite.model_validate(
                {"name": "s", "tasks": [{"plugin": "x", "name": "a"}, {"plugin": "y", "name": "a"}]}
            )
        with pytest.raises(ValidationError, match="duplicate task name 'shell-2'"):
            Suite.model_validate(
                {"name": "s", "tasks": [{"plugin": "x", "name": "shell-2"}, {"plugin": "shell"}]}
            )

    def test_empty_tasks_rejected(self) -> None:
        with pytest.raises(ValidationError):
            Suite.model_validate({"name": "s", "tasks": []})

    def test_unknown_sharding_rejected(self) -> None:
        with pytest.raises(ValidationError):
            Suite.model_validate({"name": "s", "sharding": "random", "tasks": [{"plugin": "x"}]})

    @pytest.mark.parametrize("filename", sorted(p.name for p in EXAMPLES.glob("*.yaml")))
    def test_example_suites_load(self, filename: str) -> None:
        suite = Suite.from_yaml(EXAMPLES / filename)
        assert suite.tasks
        assert isinstance(suite.sharding, ShardingStrategy)

    def test_non_mapping_yaml_rejected(self, tmp_path: Path) -> None:
        p = tmp_path / "bad.yaml"
        p.write_text("- just\n- a list\n")
        with pytest.raises(ValueError, match="mapping"):
            Suite.from_yaml(p)
