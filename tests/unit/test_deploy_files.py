"""The deployment files (compose, Dockerfile, CI) stay consistent with the code they ship."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from orchestrix.models import Suite

ROOT = Path(__file__).resolve().parents[2]


def load(name: str) -> Any:
    return yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))


def test_compose_runs_the_whole_system() -> None:
    services = load("docker-compose.yml")["services"]
    assert {"redis", "mongo", "postgres", "controller", "worker"} <= set(services)
    controller = services["controller"]
    assert controller["environment"]["ORX_SQL_URL"].startswith("postgresql://")
    assert controller["environment"]["ORX_MONGO_URL"].startswith("mongodb://")
    worker = services["worker"]
    assert worker["build"]["target"] == "worker"
    assert worker["deploy"]["replicas"] == 2
    assert "--auto-tags" in worker["command"]
    # Only one service builds each image (parallel builds of one tag race on classic builders).
    tags = [s["image"] for s in services.values() if "build" in s]
    assert len(tags) == len(set(tags))


def test_dockerfile_targets_and_non_root() -> None:
    text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    targets = set(re.findall(r"^FROM \S+ AS (\S+)$", text, flags=re.MULTILINE))
    assert {"controller", "worker"} <= targets
    assert text.count("USER orx") == 2
    assert text.count("HEALTHCHECK") == 2


def test_ci_smoke_suite_is_valid_and_reaches_the_controller_by_service_name() -> None:
    suite = Suite.model_validate(load("examples/suites/ci_smoke.yaml"))
    urls = [t.params.get("url") for t in suite.tasks if t.plugin == "http_check"]
    assert urls == ["http://controller:8000/health"]
    assert "controller" in load("docker-compose.yml")["services"]


def test_github_workflow_covers_linux_compose_and_windows() -> None:
    jobs = load(".github/workflows/ci.yml")["jobs"]
    assert jobs["windows"]["runs-on"] == "windows-latest"
    steps = " ".join(str(s.get("run", "")) for s in jobs["compose-smoke"]["steps"])
    assert "docker compose up" in steps
    assert "examples/suites/ci_smoke.yaml" in steps


def test_jenkinsfile_publishes_junit_and_tears_down() -> None:
    text = (ROOT / "Jenkinsfile").read_text(encoding="utf-8")
    for stage in ("Lint", "Unit tests", "Build images", "Stack up", "Smoke suite"):
        assert f"stage('{stage}')" in text
    assert "junit testResults" in text
    assert "down -v" in text.split("post {", 1)[1]
