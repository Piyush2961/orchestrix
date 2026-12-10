# Orchestrix

Distributed, plugin-based Python automation framework: splits automation jobs (tests, scripts,
ONNX Runtime benchmarks) across worker machines, runs them in parallel with retries and timeouts,
stores results in MongoDB and SQL, and publishes reports to Jenkins and GitHub.

> Status: **Phase 1** (skeleton, config, data models, tooling).

## Quickstart

```bash
uv sync
uv run orx validate examples/suites/smoke.yaml
uv run pytest
uv run mypy
uv run ruff check .
```

## Configuration

All settings come from environment variables prefixed with `ORX_` (or a `.env` file), e.g.
`ORX_REDIS_URL`, `ORX_MONGO_URL`, `ORX_SQL_URL`. See `src/orchestrix/config.py`.
