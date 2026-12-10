from __future__ import annotations

from typing import Any

import pytest

from orchestrix.controller.planner import (
    STRATEGIES,
    ByTag,
    ByTask,
    RoundRobin,
    plan_suite,
    strategy_for,
)
from orchestrix.models import ShardingStrategy, Suite


def suite(sharding: str = "by_task", **defaults: Any) -> Suite:
    return Suite.model_validate(
        {
            "name": "s",
            "sharding": sharding,
            "defaults": defaults,
            "tasks": [
                {"plugin": "a", "repeat": 3},
                {"plugin": "b", "tags": ["windows", "gpu"]},
                {"plugin": "c", "repeat": 2, "tags": []},
            ],
        }
    )


def plugins(s: Suite) -> list[str]:
    return [p.spec.plugin for p in plan_suite(s, "r")]


def test_every_sharding_option_has_a_strategy() -> None:
    assert set(STRATEGIES) == set(ShardingStrategy)
    for name, cls in STRATEGIES.items():
        assert isinstance(strategy_for(name), cls)


def test_by_task_keeps_suite_order_on_the_shared_stream() -> None:
    plan = plan_suite(suite("by_task"), "r")
    assert [p.spec.plugin for p in plan] == ["a", "a", "a", "b", "c", "c"]
    assert {p.tag for p in plan} == {None}
    assert {p.spec.run_id for p in plan} == {"r"}
    assert len({p.spec.task_id for p in plan}) == 6


def test_round_robin_interleaves_suite_entries() -> None:
    assert plugins(suite("round_robin")) == ["a", "b", "c", "a", "c", "a"]
    assert {p.tag for p in plan_suite(suite("round_robin"), "r")} == {None}


def test_by_tag_routes_on_first_tag_and_leaves_untagged_shared() -> None:
    plan = plan_suite(suite("by_tag"), "r")
    assert [(p.spec.plugin, p.tag) for p in plan] == [
        ("a", None),
        ("a", None),
        ("a", None),
        ("b", "windows"),
        ("c", None),
        ("c", None),
    ]


def test_suite_defaults_tags_are_routed_too() -> None:
    plan = plan_suite(suite("by_tag", tags=["linux"]), "r")
    # "a" inherits the default; "c" explicitly opted out with tags: []
    assert [p.tag for p in plan] == ["linux"] * 3 + ["windows", None, None]


@pytest.mark.parametrize("strategy", [ByTask(), RoundRobin(), ByTag()])
def test_strategies_neither_drop_nor_duplicate_tasks(strategy: Any) -> None:
    groups = suite().to_task_groups("r")
    plan = strategy.plan(groups)
    expected = sorted(spec.task_id for group in groups for spec in group)
    assert sorted(p.spec.task_id for p in plan) == expected


def test_to_task_specs_is_the_flattened_groups() -> None:
    s = suite()
    assert [t.plugin for t in s.to_task_specs("r")] == ["a", "a", "a", "b", "c", "c"]
