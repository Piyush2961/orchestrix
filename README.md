# Orchestrix

Distributed, plugin-based Python automation framework: splits automation jobs (tests, scripts,
ONNX Runtime benchmarks) across worker machines, runs them in parallel with retries and timeouts,
stores results in MongoDB and SQL, and publishes reports to Jenkins and GitHub.

> Status: **Phase 3** (Redis Streams queue, distributed workers with process isolation and
> timeouts, on top of the Phase 2 plugin system and local runner).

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

## Distributed run (Redis Streams)

```bash
uv run orx worker --id w1                 # terminal 1 (add -t windows / -t gpu for tagged work)
uv run orx worker --id w2                 # terminal 2
uv run orx run examples/suites/distributed_demo.yaml   # 20 tasks; one hangs and is killed at 3 s
```

How it works:

1. `orx run` validates the suite and `XADD`s each task to `orx:tasks` (or `orx:tasks:<tag>` when
   the suite uses `sharding: by_tag`), then follows `orx:results:<run_id>`.
2. Workers share consumer group `orx-workers`, so each task goes to exactly one worker. A worker
   only reads when it has a free slot (`-c/--concurrency`, default 1).
3. Each task runs in a **separate child process** (`python -m orchestrix.worker.child`), so a
   plugin crash, leak or hang can't take the worker down. The child's whole process tree is
   killed `timeout_s + ORX_KILL_GRACE_S` after it starts.
4. The worker publishes the result, *then* `XACK`s. If it dies before acking, the message stays
   in the Pending Entries List (recovered by the Phase 4 reaper). Unparseable messages go to
   `orx:dead`.
5. Ctrl+C / SIGTERM stops taking new tasks and finishes in-flight ones; press again to force.

Retries with backoff, heartbeats, `XAUTOCLAIM` recovery and the HTTP controller arrive in
Phases 4 and 5.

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
`ORX_REDIS_URL`, `ORX_REDIS_PREFIX` (default `orx`), `ORX_WORKER_CONCURRENCY`,
`ORX_KILL_GRACE_S`, `ORX_MONGO_URL`. See `src/orchestrix/config.py`.

`ORX_EXTRA_PLUGINS='["my_module:MyPlugin"]'` loads plugins that aren't packaged with an entry
point (handy while developing one).

## Local infrastructure (macOS)

Distributed runs need Redis; integration tests and docker-compose need a Docker engine.

```bash
brew install redis && brew services start redis     # redis://localhost:6379
brew install colima docker docker-compose && colima start
```
