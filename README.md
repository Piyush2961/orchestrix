# Orchestrix

Distributed, plugin-based Python automation framework: splits automation jobs (tests, scripts,
ONNX Runtime benchmarks) across worker machines, runs them in parallel with retries and timeouts,
stores results in MongoDB and SQL, and publishes reports to Jenkins and GitHub.

> Status: **Phase 5**: FastAPI controller and an `orx` CLI that talks to it, on top of the
> Phase 4 fault tolerance (heartbeats, leases, retries), the Phase 3 Redis Streams workers and
> the Phase 2 plugin system.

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

## Distributed run (controller + workers)

```bash
uv run orx controller                     # terminal 1: HTTP API on ORX_CONTROLLER_URL (:8000)
uv run orx worker --id w1                 # terminal 2 (add -t windows / -t gpu for tagged work)
uv run orx worker --id w2                 # terminal 3
uv run orx run examples/suites/distributed_demo.yaml      # submit and follow live
uv run orx run -d examples/suites/distributed_demo.yaml   # or: print the run id and return
uv run orx status <run_id> --watch        # live progress bar and task table
uv run orx status                         # recent runs
uv run orx report <run_id> -v             # final report (exit 0/1, like `orx run`)
uv run orx cancel <run_id>                # queued tasks are skipped
uv run orx workers                        # workers with a live heartbeat
```

The CLI only talks HTTP to the controller (`ORX_CONTROLLER_URL`, default
`http://localhost:8000`); it never needs Redis credentials. If the controller is unreachable,
commands exit `2`. `orx run --local` still runs a suite in-process with no infrastructure.

### Controller

| Endpoint | |
|---|---|
| `GET /health` | `ok`, or `degraded` when Redis is unreachable; number of active runs |
| `POST /runs` | body `{"suite": {...}}` → `201 {run_id, total, warnings}`; `422` listing every problem (invalid suite, bad plugin params); unknown plugins are only warnings |
| `GET /runs?limit=20` | recent runs, newest first |
| `GET /runs/{run_id}` | run status, counts and per-task state (`queued`, `retrying`, `passed`, …) |
| `POST /runs/{run_id}/cancel` | `409` if the run already finished |
| `GET /workers` | live workers (from heartbeats) |

Interactive docs are at `/docs`. Pieces (`src/orchestrix/controller/`):

- `planner.py`: turns a suite into an ordered task list behind one `Strategy` interface:
  `ByTask` (suite order), `RoundRobin` (interleaves suite entries, A1 B1 C1 A2 …, so every
  entry makes early progress) and `ByTag` (routes each task to `orx:tasks:<first tag>`, which
  only workers started with that `-t` read). No strategy pins a task to a *named* worker: a
  message waiting in a dead worker's private stream was never delivered, so nothing would
  reclaim it. Spreading work across live workers is what the shared consumer group does.
- `run_tracker.py`: per-run state machine `pending → running → completed | failed`, and
  `cancelled` from either non-terminal state; illegal transitions raise. A follower task per run
  folds `orx:results:<run_id>` into the run. The results stream is the source of truth and
  folding is idempotent: the first final result settles a task, a non-final one marks it
  `retrying`, duplicates are ignored.
- `store.py`: runs are persisted in Redis (`orx:run:<id>`, indexed by `orx:runs` and
  `orx:runs:active`) together with the results-stream cursor. A restarted controller resumes
  every active run from its cursor, and re-enqueues a run it crashed while submitting (duplicates
  are harmless under at-least-once delivery). Phase 6 adds MongoDB/SQL history.
- Cancel sets `orx:cancelled:<run_id>`; workers then publish a final `skipped` result ("run
  cancelled") for that run's tasks instead of running them. Tasks already running finish.

How it works:

1. The controller validates the suite, plans it and `XADD`s each task to `orx:tasks` (or
   `orx:tasks:<tag>` with `sharding: by_tag`), then follows `orx:results:<run_id>`.
2. Workers share consumer group `orx-workers`, so each task goes to exactly one worker. A worker
   only reads when it has a free slot (`-c/--concurrency`, default 1).
3. Each task runs in a **separate child process** (`python -m orchestrix.worker.child`), so a
   plugin crash, leak or hang can't take the worker down. The child's whole process tree is
   killed `timeout_s + ORX_KILL_GRACE_S` after it starts.
4. The worker publishes the result, *then* `XACK`s. If it dies before acking, the message stays
   in the Pending Entries List and another worker reclaims it (below). Unparseable messages go
   to `orx:dead`.
5. Ctrl+C / SIGTERM stops taking new tasks and finishes in-flight ones; press again to force.

### Fault tolerance

| Mechanism | How |
|---|---|
| Heartbeat | Every `ORX_HEARTBEAT_INTERVAL_S` (5 s) a worker sets `orx:hb:<id>` with a `ORX_HEARTBEAT_TTL_S` (15 s) expiry. A clean shutdown deletes it. |
| Leases | On the same tick the worker resets the PEL idle time of each message it is running (`XCLAIM … JUSTID`, in a Lua script that first checks it still owns the message). A long task on a live worker therefore never looks abandoned, however long its `timeout_s`. |
| Reaper | Every worker, whenever it has a free slot, runs `XAUTOCLAIM` for messages idle longer than `ORX_RECLAIM_GRACE_S` (30 s). Those belong to dead workers, and it runs them itself as the same attempt. There's no central reaper to keep alive. |
| Poison tasks | A message handed out more than `ORX_MAX_DELIVERIES` (3) times keeps killing its workers. It gets a final `error` result and goes to `orx:dead` instead of taking down the fleet. |
| Retries | `error` and `timeout` (not `failed`) are retried up to `max_retries`. The worker publishes the attempt with `final: false`, then one Lua script `ZADD`s the next attempt to `orx:delayed`, due after `min(ORX_RETRY_MAX_DELAY_S, ORX_RETRY_BASE_S * 2**attempt)` plus up to `ORX_RETRY_JITTER` × that, and `XACK`s the failed one. Workers move due retries back onto their stream. The scripts use Redis's clock, so worker clocks needn't agree. |
| Idempotency | Delivery is at-least-once, so an attempt can run twice (a worker presumed dead was only slow). Results carry `(task_id, attempt, final)`; the controller settles each task on its first final result and ignores the rest. A duplicate retry of the same attempt is the same `orx:delayed` member, so it's scheduled once. |
| Graceful shutdown | SIGTERM stops intake. In-flight tasks get `ORX_SHUTDOWN_TIMEOUT_S` (30 s) to finish, with leases renewed meanwhile. Whatever is still running is then killed (whole process tree) and left pending for another worker. |

Try it: start the controller and two workers, `orx run examples/suites/chaos_demo.yaml`, then `kill -9` one worker
mid-run. All 8 tasks still pass; the survivor logs `reclaimed task … (delivery #2)`. With
default settings recovery takes about 30 s. Set `ORX_HEARTBEAT_INTERVAL_S=1 ORX_HEARTBEAT_TTL_S=3
ORX_RECLAIM_GRACE_S=4` on the workers to see it in a few seconds.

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
`ORX_KILL_GRACE_S`, the liveness and retry settings in the table above, `ORX_MONGO_URL`. See
`src/orchestrix/config.py`. Invalid combinations are rejected, e.g. a reclaim grace period that
isn't longer than the heartbeat interval.

`ORX_EXTRA_PLUGINS='["my_module:MyPlugin"]'` loads plugins that aren't packaged with an entry
point (handy while developing one).

## Local infrastructure (macOS)

Distributed runs need Redis; integration tests and docker-compose need a Docker engine.

```bash
brew install redis && brew services start redis     # redis://localhost:6379
brew install colima docker docker-compose && colima start
```
