from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from orchestrix import __version__
from orchestrix.cli import app
from orchestrix.config import Settings

runner = CliRunner()
SMOKE = Path(__file__).resolve().parents[2] / "examples" / "suites" / "smoke.yaml"


def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORX_REDIS_URL", "redis://redis:6379/1")
    monkeypatch.setenv("ORX_HEARTBEAT_TTL_S", "30")
    s = Settings()
    assert s.redis_url == "redis://redis:6379/1"
    assert s.heartbeat_ttl_s == 30


def test_cli_version() -> None:
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_cli_validate_ok() -> None:
    result = runner.invoke(app, ["validate", str(SMOKE)])
    assert result.exit_code == 0, result.output
    assert "7 tasks" in result.output


def test_cli_validate_bad_suite(tmp_path: Path) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("name: x\ntasks: []\n")
    result = runner.invoke(app, ["validate", str(bad)])
    assert result.exit_code == 1
    assert "Invalid suite" in result.output
