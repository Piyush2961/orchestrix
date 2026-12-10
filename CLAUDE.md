# Orchestrix: conventions for AI agents

- Python 3.12, `src/` layout, managed with `uv` (`uv sync`, `uv run ...`).
- Type hints everywhere; `uv run mypy` (strict) must pass.
- `uv run ruff check . && uv run ruff format --check .` must pass.
- Test-first: add/extend tests under `tests/unit` (pure logic) or `tests/integration`
  (real Redis/Mongo via testcontainers, marked `@pytest.mark.integration`).
- Pydantic v2 models for anything crossing a process boundary (queue, API, storage).
- Must stay cross-platform (Linux + Windows): `pathlib`, no `fork`-only code, no POSIX-only signals
  without a Windows fallback.
- Build plan lives in the project brief; work one phase at a time.
