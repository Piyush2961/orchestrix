# Orchestrix

Distributed, plugin-based Python automation framework: splits automation jobs (tests, scripts,
ONNX Runtime benchmarks) across worker machines, runs them in parallel with retries and timeouts,
stores results in MongoDB and SQL, and publishes reports to Jenkins and GitHub.

> Status: **Phase 2** (plugin system, `shell` + `pytest` plugins, local runner).

## Quickstart

```bash
uv sync
uv run orx plugins                                       # list installed plugins
uv run orx validate examples/suites/smoke.yaml           # check suite + plugin params
uv run orx run examples/suites/smoke.yaml --local -j 4   # run in-process, 4 at a time
uv run pytest && uv run mypy && uv run ruff check .
```

`orx run` exits `0` when every task passed or was skipped and `1` otherwise, so it can gate CI.
Add `-v` to print the output tail of non-passing tasks.

## Plugins

A plugin is a `BasePlugin[ParamsModel]` subclass. The base class's `execute()` is a template
method: it validates params against the plugin's pydantic model, then calls
`setup -> run -> teardown` (teardown always runs) and turns the returned `PluginOutcome`, or any
exception, into a `TaskResult`.

```python
class MyParams(BaseModel):
    url: str


class MyPlugin(BasePlugin[MyParams]):
    name = "my_plugin"
    ParamsModel = MyParams

    def run(self, params: MyParams) -> PluginOutcome:
        ...
        return PluginOutcome(status="passed", metrics={"latency_ms": 12.3})
```

Plugins are discovered through the `orchestrix.plugins` entry-point group, so a separate package
adds one with no change to Orchestrix:

```toml
[project.entry-points."orchestrix.plugins"]
my_plugin = "my_pkg.plugins:MyPlugin"
```

| Plugin | Params | Passes when |
|---|---|---|
| `shell` | `command` (string → system shell, list → exec), `cwd`, `env`, `expect_exit_code` | exit code matches |
| `pytest` | `path`, `markers` (`-m`), `keyword` (`-k`), `cwd`, `python`, `extra_args` | pytest exits 0 (exit 5 = no tests → `skipped`) |

Timeouts kill the **whole process tree** (process group on POSIX, `taskkill /T` on Windows), so a
command that spawned children can't hang the runner.

## Configuration

All settings come from environment variables prefixed with `ORX_` (or a `.env` file), e.g.
`ORX_REDIS_URL`, `ORX_MONGO_URL`, `ORX_SQL_URL`. See `src/orchestrix/config.py`.

## Local infrastructure (macOS)

Phase 3+ needs Redis; integration tests and docker-compose need a Docker engine.

```bash
brew install redis && brew services start redis     # redis://localhost:6379
brew install colima docker docker-compose && colima start
```
