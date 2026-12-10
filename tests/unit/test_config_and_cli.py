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


def test_storage_urls_empty_means_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings().mongo_url is None  # Mongo is opt-in
    monkeypatch.setenv("ORX_SQL_URL", "")
    monkeypatch.setenv("ORX_MONGO_URL", "  ")
    s = Settings()
    assert s.sql_url is None and s.mongo_url is None


def test_db_commands_migrate_and_report(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'orx.db'}"
    before = runner.invoke(app, ["db", "current", "--url", url])
    assert before.exit_code == 0 and "needs upgrade" in before.output
    up = runner.invoke(app, ["db", "upgrade", "--url", url])
    assert up.exit_code == 0, up.output
    after = runner.invoke(app, ["db", "current", "--url", url])
    assert "up to date" in after.output
    down = runner.invoke(app, ["db", "downgrade", "base", "--url", url])
    assert down.exit_code == 0 and "None" in down.output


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


def test_local_run_writes_junit_and_html(tmp_path: Path) -> None:
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        "name: local-reports\n"
        "tasks:\n"
        "  - plugin: shell\n    name: ok\n    params: {command: [python, -c, 'print(1)']}\n"
        "  - plugin: shell\n    name: bad\n    max_retries: 0\n"
        "    params: {command: [python, -c, 'import sys; sys.exit(3)']}\n"
    )
    junit, page = tmp_path / "junit.xml", tmp_path / "report.html"
    result = runner.invoke(
        app, ["run", str(suite), "--local", "--junit", str(junit), "--html", str(page)]
    )
    assert result.exit_code == 1, result.output  # one task failed
    xml = junit.read_text(encoding="utf-8")
    assert 'name="local-reports"' in xml and 'tests="2" failures="1"' in xml
    assert '<testcase classname="local-reports.shell" name="bad"' in xml
    assert "bad" in page.read_text(encoding="utf-8")


def test_utf8_streams_survive_a_cp1252_pipe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Windows pipes default to cp1252, which can't encode spinners or check marks."""
    import io
    import sys

    from orchestrix.cli import utf8_streams

    raw = io.BytesIO()
    stream = io.TextIOWrapper(raw, encoding="cp1252")
    monkeypatch.setattr(sys, "stdout", stream)
    utf8_streams()
    print("⠹ ✅", end="", file=stream)
    stream.flush()
    assert raw.getvalue().decode("utf-8") == "⠹ ✅"
