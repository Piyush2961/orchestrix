# Orchestrix

[![CI](https://github.com/Piyush2961/orchestrix/actions/workflows/ci.yml/badge.svg)](https://github.com/Piyush2961/orchestrix/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)
![Linux | Windows | macOS](https://img.shields.io/badge/platform-linux%20%7C%20windows%20%7C%20macos-lightgrey)

Orchestrix is a distributed, plugin-based Python automation framework. It splits automation
jobs (test suites, scripts, HTTP checks, ONNX Runtime benchmarks) across worker machines and
runs them in parallel with timeouts, retries and crash recovery. Results go to MongoDB and SQL,
and reports go to Jenkins (JUnit), GitHub (commit statuses, PR comments) and HTML.

![demo: orx run through the controller on two workers, a p95 regression gate failing the run, and the latency history](docs/images/demo.gif)

- **Distributed:** a FastAPI controller plans each run onto Redis Streams. Any number of
  workers on Linux, Windows or macOS pull tasks from it. Tags route work to the right machines,
  for example DirectML tasks only to Windows GPU boxes.
- **Fault tolerant:**
  - At-least-once delivery, with idempotent result handling.
  - Heartbeats and lease renewal; tasks from dead workers are reclaimed with `XAUTOCLAIM`.
  - Exponential backoff with jitter.
  - Poison-message dead-lettering.
  - Every task runs in its own child process and is killed as a whole process tree on timeout.
- **Pluggable:** plugins are typed `BasePlugin[Params]` classes discovered through Python entry
  points. Built in: `shell`, `pytest`, `http_check` and `onnx_benchmark`. The ONNX plugin
  reports p50/p95/p99 latency per execution provider (CPU, DirectML, CUDA, CoreML, …) and has a
  p95 regression gate.
- **Remembers:** run, task and benchmark history lives in SQL (SQLite or PostgreSQL, with
  Alembic migrations), with flaky-test detection and latency trends. Raw attempts and logs live
  in MongoDB.
- **CI-native:** `orx run` exits non-zero on failure. It writes JUnit, HTML and Markdown
  reports and posts GitHub statuses. The repo ships a `docker-compose.yml`, a `Jenkinsfile` and
  GitHub Actions (Linux plus a native Windows worker).

## Five-minute quickstart

You need Docker with Compose v2. Nothing else: no Python and no Redis on the host.

```bash
git clone https://github.com/Piyush2961/orchestrix.git && cd orchestrix
docker compose up -d --build --wait          # redis, mongo, postgres, controller, 2 workers (~2 min first time)
docker compose run --rm cli workers          # the two live workers
docker compose run --rm cli run examples/suites/ci_smoke.yaml
docker compose run --rm cli run examples/suites/onnx_regression_gate.yaml   # exits 1: the gate trips
docker compose run --rm cli history bench tiny_cnn                          # latency history (Postgres)
```

Then open:

- <http://localhost:8000/docs> for the API.
- <http://localhost:8000/runs/RUN_ID/report.html>, using a run id printed above, for the HTML
  report.

`docker compose down -v` removes everything.

With [uv](https://docs.astral.sh/uv/) you can drive the same stack from the host, or run
without any infrastructure:

```bash
uv sync
uv run orx run examples/suites/ci_smoke.yaml --junit reports/junit.xml --html reports/run.html
uv run orx run examples/suites/smoke.yaml --local -j 4    # in-process: no controller, no Redis
uv run orx info                                           # OS, CPU, ONNX Runtime providers
uv run pytest && uv run mypy && uv run ruff check .       # 280+ tests; Redis/Mongo/Postgres via testcontainers
```

## Architecture

```mermaid
flowchart LR
    subgraph clients["Clients"]
        CLI["orx CLI<br/>(laptop, Jenkins, GitHub Actions)"]
    end

    subgraph control["Controller · FastAPI"]
        API[REST API] --> Planner["Planner<br/>(by_task · round_robin · by_tag)"]
        API --> Tracker["RunTracker<br/>state machine"]
        Tracker --> Bus(("EventBus"))
        Bus --> Reporters["Reporters<br/>JUnit · HTML · Markdown · GitHub"]
    end

    subgraph redis["Redis Streams"]
        Tasks[["orx:tasks<br/>orx:tasks:&lt;tag&gt;"]]
        Results[["orx:results:&lt;run&gt;"]]
        Delayed[("orx:delayed<br/>retries")]
        HB[("orx:hb:&lt;worker&gt;<br/>heartbeats")]
    end

    subgraph workers["Workers · Linux / Windows / macOS"]
        W1["worker (linux)"]
        W2["worker (windows, directml)"]
        Child["child process per task<br/>shell · pytest · http_check · onnx_benchmark"]
    end

    subgraph storage["Storage"]
        PG[("PostgreSQL / SQLite<br/>runs · tasks · benchmarks")]
        Mongo[("MongoDB<br/>attempts · logs")]
    end

    CLI -- "HTTP: submit, follow, history" --> API
    Planner -- XADD --> Tasks
    Tasks -- "XREADGROUP (consumer group)" --> W1 & W2
    W1 & W2 --> Child
    W1 & W2 -- "XADD result, then XACK" --> Results
    W1 & W2 -. "retry with backoff" .-> Delayed
    W1 & W2 -. heartbeat .-> HB
    Results -- follow --> Tracker
    Tracker -- "idempotent upserts" --> PG & Mongo
```

One run, end to end:

1. `orx run suite.yaml` posts the suite to the controller.
2. The controller validates the suite and every task's plugin params, plans the order and
   routing, and `XADD`s one message per task.
3. Workers in the `orx-workers` consumer group each take a task when they have a free slot.
   Each task runs in a child process; the worker publishes the result and then acknowledges the
   message.
4. The controller's run tracker folds results into the run's state. It writes the results to
   SQL and Mongo and emits events, which drive the reporters.
5. The CLI follows the run over HTTP and exits `0`, `1` (a task failed) or `2` (infrastructure
   problem).

The CLI never needs Redis or database credentials. Workers need only Redis.

## Design decisions

| Decision | Why |
|---|---|
| **Redis Streams with consumer groups, not Celery or RQ** | The fault-tolerance semantics are the point of the project, so they are explicit and testable rather than hidden in a framework. A consumer group gives exactly one consumer per message. The Pending Entries List and `XAUTOCLAIM` give crash recovery. A Lua script makes "schedule the retry, then ack the attempt" atomic. |
| **At-least-once delivery plus idempotency, not exactly-once** | Exactly-once delivery doesn't exist across a network. Instead every result carries `(task_id, attempt, final)`. The controller settles each task on its first final result, and both stores use insert-if-absent upserts, so duplicates are harmless. |
| **Leases renewed by heartbeat** | A fixed visibility timeout forces a bad choice: either long tasks get stolen, or recovery from a dead worker is slow. Renewing the lease of each in-flight message on every heartbeat means a live worker is never robbed, however long its task runs. |
| **One child process per task** | A plugin that segfaults, leaks memory or hangs only kills its child. The worker kills the whole process tree on timeout (a process group on POSIX, `taskkill /T` on Windows). This costs about 100 ms per task, which is cheap next to a test suite or a benchmark. |
| **Controller is the only writer to the databases** | Workers stay simple and need only Redis credentials. Storage outages don't stall runs: storage keeps its own cursor on the results stream and catches up. |
| **SQL and MongoDB, not one store** | Run history, flaky detection (a `ROW_NUMBER()` window function) and benchmark trends are relational queries. Plugin output is schema-less: arbitrary metrics, labels and logs. Each store does what it is good at, behind repository interfaces. |
| **Template Method plugins with pydantic params, discovered through entry points** | Validation, lifecycle and error handling live in one place, and a plugin only writes `run()`. Bad params are rejected at submit time for every task at once, not halfway through a run. A third-party package adds a plugin with no change to Orchestrix. |
| **Observer `EventBus` for reporting** | The local runner, the worker and the controller publish the same four events. Reporters subscribe without knowing who runs the suite, and a failing reporter never fails the run. |
| **Strategy pattern for sharding, never "pin to worker X"** | A message pinned to a dead worker's private queue would never be delivered, so nothing would reclaim it. Routing is by capability tag instead: OS and ONNX accelerator, detected by `--auto-tags`. |
| **A benchmark errors rather than silently changing provider** | If DirectML is requested but can't initialise, ONNX Runtime quietly runs on the CPU. Orchestrix reports that as an error, unless `allow_fallback` is set, so a CPU number is never recorded as a GPU one. |
| **Cross-platform from day one** | No `fork` and no POSIX-only signals. CI runs the unit tests and a real distributed run on a native Windows worker. That is how the cp1252 console crash and the silent DirectML fallback were found and fixed. |

## Docker and CI

| File | What it does |
|---|---|
| `Dockerfile` | Builds two targets, `controller` and `worker`. Dependencies are resolved by uv from `uv.lock` in a build stage and copied as a venv into `python:3.12-slim`. Runs as non-root (uid 10001) with healthchecks. The worker adds the `onnx` extra and the example models. Also builds with the classic, non-BuildKit builder. |
| `docker-compose.yml` | Runs redis, mongo, postgres, the controller (on `:8000`, `ORX_PORT` to change), the `worker` service with 2 replicas (`--scale worker=N`), and a `cli` service for running `orx` inside the network. |
| `.github/workflows/ci.yml` | Four jobs. **lint**: ruff, plus mypy strict for Linux and for Windows. **test-linux**: every test, with Redis, Mongo and Postgres through testcontainers. **compose-smoke**: `docker compose up`, then the smoke suite through the controller, with the Markdown summary in the job summary and an `orchestrix/ci-smoke` commit status. **windows**: unit tests, ONNX Runtime with DirectML in-process, then a controller and a native Windows worker running a distributed suite. |
| `Jenkinsfile` | A declarative pipeline: Checkout → Setup (uv) → Lint → Unit tests → Build images → Stack up → Smoke suite. Afterwards it publishes JUnit (`reports/*.xml`), archives the HTML report and compose logs, and always runs `compose down -v`. The smoke suite runs in the compose network, so it works on bare agents and on containerised ones. |

The Jenkins test trend comes from the JUnit reports: the unit tests plus the Orchestrix smoke
run.

![Jenkins test result trend](docs/images/jenkins-test-trend.png)

The HTML report, as `--html` writes it and the controller serves it at
`/runs/<id>/report.html`:

![HTML report of a run with a failed regression gate](docs/images/html-report.png)

## Project layout

```text
src/orchestrix/
  cli.py                 orx: run, status, report, cancel, controller, worker, workers, history, db, info
  models.py              Suite / TaskSpec / TaskResult (pydantic v2, the wire format)
  controller/            FastAPI app, planner strategies, run tracker (state machine), run store
  queue/                 TaskQueue interface: Redis Streams + in-memory implementations
  worker/                agent (leases, reclaim, retries, shutdown), subprocess executor, capabilities
  plugins/               BasePlugin template, entry-point registry, shell/pytest/http_check/onnx_benchmark
  storage/               SQL repositories + Alembic migrations, Mongo sink, benchmark extraction
  reporters/             console, JUnit, HTML (Jinja2), Markdown, GitHub
  events.py              EventBus + run events
examples/suites/         ready-to-run suites (smoke, distributed, chaos, ONNX, CI)
examples/models/         tiny_cnn.onnx and the script that generates it reproducibly
tests/unit, tests/integration
```

---

The sections below are the detailed reference.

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
| `GET /health` | `ok`, or `degraded` when Redis or a configured store is unreachable; active runs; `storage: {"sql": true, "mongo": true}` |
| `POST /runs` | body `{"suite": {...}}` → `201 {run_id, total, warnings}`; `422` listing every problem (invalid suite, bad plugin params); unknown plugins are only warnings |
| `GET /runs?limit=20` | recent runs, newest first |
| `GET /runs/{run_id}` | run status, counts and per-task state (`queued`, `retrying`, `passed`, …); falls back to SQL once the Redis record has expired |
| `GET /runs/{run_id}/report.html` · `/junit.xml` · `/summary.md` | the run as an HTML page, JUnit XML or Markdown (live while it runs) |
| `POST /runs/{run_id}/cancel` | `409` if the run already finished |
| `GET /workers` | live workers (from heartbeats) |
| `GET /runs/{run_id}/attempts` | every attempt of every task, raw (Mongo) |
| `GET /runs/{run_id}/tasks/{task}/log?attempt=` | an attempt's captured output (Mongo); task id or name |
| `GET /history/runs?suite=&limit=` | stored runs, newest first (SQL) |
| `GET /history/tasks?suite=&name=` | one task across runs (SQL) |
| `GET /history/flaky?suite=&window=20` | flaky tasks (SQL, below) |
| `GET /history/benchmarks?model=&provider=&batch_size=` | latency trend of a model (SQL) |

The storage endpoints answer `503` when that store isn't configured or is down.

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
  are harmless under at-least-once delivery). Records expire with the results stream (7 days);
  long-term history is in SQL and Mongo (next section).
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

## Storage (MongoDB + SQL)

The controller writes each run to long-term storage while it follows it, so workers never
need database credentials. Two stores, because they answer different questions:

- **MongoDB** takes whatever a plugin produced, schema-less: `task_results` has one document per
  `(task_id, attempt)`, retried attempts included (the full result with `metrics`, `labels`,
  `stdout_tail`, plus suite, task name, commit), indexed on `{run_id, status}`. `task_logs` holds
  each attempt's output in chunks.
- **SQL** (SQLAlchemy 2.0 async; SQLite locally, PostgreSQL in Docker) holds structured
  summaries for joins and history: `runs`, `tasks` (each task's final result) and `benchmarks`
  (one row per model × provider × batch size, from latency metrics). The repositories
  (`RunRepository`, `TaskRepository`, `BenchmarkRepository` in `storage/sql.py`) hide SQLAlchemy
  from the rest of the code.

```bash
export ORX_SQL_URL=postgresql://orx:orx@localhost:5432/orx   # default: sqlite:///./orchestrix.db
export ORX_MONGO_URL=mongodb://localhost:27017                # default: off
uv run orx controller                     # applies migrations at start-up (ORX_SQL_AUTO_MIGRATE)

uv run orx history runs --suite nightly   # stored runs                       (SQL)
uv run orx history task nightly unit[2]   # one task across runs              (SQL)
uv run orx history flaky --window 20      # flaky tasks                       (SQL)
uv run orx history bench tiny_cnn -p directml -b 1   # p50/p95 trend (SQL)
uv run orx attempts <run_id>              # every attempt, retries included   (Mongo)
uv run orx logs <run_id> unit[2] -a 0     # an attempt's output               (Mongo)
uv run orx db upgrade | current | downgrade <rev>   # migrations, without the controller
```

How it stays correct:

- **Idempotent writes.** Results are at-least-once, and the controller re-writes after a failure
  or a restart, so every write is an upsert that keeps the first copy: Mongo uses
  `_id = <task_id>:<attempt>` with `$setOnInsert`; SQL uses `INSERT … ON CONFLICT DO NOTHING`
  for tasks and benchmarks (the first final result wins, as in the live view), and overwrites
  the run row with the newest snapshot.
- **Outages don't stall runs.** Storage has its own cursor on the results stream
  (`archive_cursor`). When a write fails, live progress carries on; the controller retries with
  backoff (up to 30 s), re-reading the stream from that cursor, and keeps the run "active" (so a
  restarted controller resumes it) until everything is stored.
- **Task identity across runs.** Each task has a stable `name` (`name:` in the suite, default
  `<plugin>-<position>`, repeats get `[1]`, `[2]`, …), and each run the commit under test
  (`orx run --commit`, default `$GITHUB_SHA` / `$GIT_COMMIT` / `$CI_COMMIT_SHA` or
  `git rev-parse HEAD`).
- **Flaky tasks** are those that, in their suite's last `window` completed runs, both passed and
  failed (or errored/timed out), or passed only on a retry. The query ranks recent runs per
  suite with a `ROW_NUMBER()` window function. `flips` counts outcome changes between
  consecutive runs; `mixed_commits` lists commits that saw both outcomes, which rules out a code
  change as the cause.
- **Benchmarks.** A result whose metrics include `p50_ms` / `p95_ms` (optionally per batch size:
  `bs8.p95_ms`) becomes `benchmarks` rows; model and provider come from the result's `labels`
  (`model`, `provider`) or the task params. This is what the ONNX plugin reports.

Migrations live in `src/orchestrix/storage/migrations` (shipped in the package, so an installed
controller can migrate). After changing a model: `uv run alembic revision --autogenerate -m
"…"`; a unit test fails if the models and migrations ever disagree.

## Reports

```bash
orx run suite.yaml --junit reports/junit.xml --html reports/report.html
orx run suite.yaml --markdown "$GITHUB_STEP_SUMMARY" --github     # in GitHub Actions
orx report <run_id> --junit reports/junit.xml                      # any run, later
```

| Reporter | Output |
|---|---|
| console | the Rich table `orx run` / `orx report` print (`-v`: output of non-passing tasks) |
| `--junit PATH` | JUnit XML, one `<testcase>` per task, named by the task's stable name so Jenkins (`junit 'reports/*.xml'`) can draw its test trend and per-test history. `failed` → `<failure>`, `error`/`timeout` → `<error type=…>`, `skipped` (and unfinished) → `<skipped>`; the output tail, attempts, metrics and labels go to `<system-out>` |
| `--html PATH` | one self-contained page (no external assets; light/dark), problems first, output collapsible. Jenkins archives it; the controller serves it at `/runs/<id>/report.html` |
| `--markdown PATH` | a summary table, appended (so it can target `$GITHUB_STEP_SUMMARY`) |
| `--github` | a commit status `orchestrix/<suite>` (`pending` at submit, then `success`/`failure`; branch protection can require it) and, on a pull request, one summary comment per suite, edited in place on later runs. Reads `GITHUB_TOKEN`, `GITHUB_REPOSITORY`, `GITHUB_SHA`, `GITHUB_REF` (or `ORX_GITHUB_TOKEN`/`_REPO`/`_SHA`/`_PR`) |

A reporter that fails (unwritable path, GitHub API error) prints a warning; the exit code still
reflects the tests. The controller can post statuses itself instead: set `ORX_GITHUB_TOKEN`,
`ORX_GITHUB_REPO` and, for a link to the HTML report, `ORX_PUBLIC_URL`.

**Events (Observer).** Reporters don't know who runs the suite. Runners publish to an
`EventBus` (`src/orchestrix/events.py`): `RunStarted`, `TaskStarted`, `TaskFinished` (every
attempt; `result.final` says whether another follows) and `RunCompleted`. The local runner, the
worker agent and the controller's run tracker publish; reporters subscribe
(`reporter.attach(bus)`). A failing handler never stops the others or the publisher, and the
controller runs handlers off its event loop (`emit_async`) so a slow GitHub call can't stall it.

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
| `http_check` | `url`, `method`, `headers`, `json`/`body`, `expect_status` (code or list), `expect_text`, `expect_json` (subset match), `max_latency_ms`, `timeout_s` | every expectation holds (connection errors are `error`, so they're retried) |
| `onnx_benchmark` | `model_path`, `providers`, `batch_sizes`, `warmup`, `iterations`, `max_p95_ms`, `allow_fallback`, `input_shapes`, `intra_op_threads`, `graph_optimization`, `seed` | every batch size's p95 is within `max_p95_ms` (below) |

Timeouts kill the **whole process tree** (process group on POSIX, `taskkill /T` on Windows), so a
command that spawned children can't hang the runner.

## ONNX Runtime benchmarks

```bash
uv run orx run examples/suites/onnx_regression_gate.yaml --local   # exits 1: the gate trips
uv run orx run examples/suites/onnx_benchmark.yaml --local          # CPU (+ DirectML on Windows)
uv run orx history bench tiny_cnn --provider cpu                    # trend, from SQL
```

`onnx_benchmark` loads a model with `onnxruntime.InferenceSession`, makes random inputs that
match `session.get_inputs()` (the first dimension is the batch; other symbolic dimensions come
from `input_shapes` or default to 1), runs `warmup` untimed inferences (lazy initialisation,
kernel selection, caches), then times `iterations` runs per batch size with
`time.perf_counter_ns()`.

- **Metrics:** `p50_ms`, `p95_ms`, `p99_ms`, `mean_ms`, `min_ms`, `max_ms`, `throughput_ips`;
  prefixed `bs<N>.` when several batch sizes are measured. Percentiles, not just the mean,
  because tail latency is what regresses first.
- **Labels:** `model`, `provider` (what actually ran: `cpu`, `directml`, `cuda`, …),
  `execution_provider`, `onnxruntime`, `device`, `os`, `cpu`. SQL storage turns each batch size
  into a `benchmarks` row, so `orx history bench` can show "p95 of tiny_cnn on DirectML over
  the last 30 runs".
- **Regression gate:** with `max_p95_ms`, the task **fails** when any batch size's p95 is over
  budget; the numbers are still recorded.
- **Execution providers:** names (`DmlExecutionProvider`) or aliases (`cpu`, `directml`,
  `cuda`, `coreml`, `qnn`, `openvino`). The first is the one being measured: if it isn't
  available the task **errors** rather than quietly timing the CPU, unless `allow_fallback`.
  Providers after the first are ONNX Runtime's per-operator fallback. DirectML sessions get
  the settings it requires (no memory pattern, sequential execution).
- **Dependencies:** the `onnx` extra (`pip install 'orchestrix[onnx]'`) installs NumPy and
  `onnxruntime`, or `onnxruntime-directml` on Windows. Workers without it still run every other
  plugin; an ONNX task there errors with that hint.

`examples/models/tiny_cnn.onnx` (370 KiB, a 3-block CNN over 3×224×224 images with a dynamic
batch) is generated reproducibly by `examples/models/make_model.py`. Models from the ONNX Model
Zoo (SqueezeNet, ResNet, MobileNet) work the same way.

### Windows worker (DirectML)

DirectML is ONNX Runtime's DirectX 12 backend: any DX12 GPU (NVIDIA, AMD, Intel, Qualcomm) on
Windows, the same layer Windows ML is built on. On the Windows machine, from a clone of this
repo:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\windows-worker.ps1 -RedisUrl redis://<controller-host>:6379/0
```

It installs uv if needed, runs `uv sync --extra onnx`, prints `orx info` (OS, CPU, ONNX
Runtime version and providers), then starts `orx worker --auto-tags`. Auto-tags add the OS
(`windows`/`linux`/`macos`) and each local accelerator ONNX Runtime offers (`directml`, `cuda`,
`coreml`, …), so with `sharding: by_tag` a task tagged `windows` or `directml` only goes to
machines that can run it, while untagged tasks go to every worker. The worker itself is
cross-platform: child processes via `asyncio.create_subprocess_exec` (Proactor loop),
`taskkill /T` for timeouts, Ctrl+C for shutdown.

## Configuration

All settings come from environment variables prefixed with `ORX_` (or a `.env` file), e.g.
`ORX_REDIS_URL`, `ORX_REDIS_PREFIX` (default `orx`), `ORX_WORKER_CONCURRENCY`,
`ORX_KILL_GRACE_S`, the liveness and retry settings in the table above, and storage:
`ORX_SQL_URL` (default `sqlite:///./orchestrix.db`; empty disables), `ORX_SQL_AUTO_MIGRATE`
(default true), `ORX_MONGO_URL` (default off), `ORX_MONGO_DB` (default `orchestrix`), and
reporting: `ORX_PUBLIC_URL`, `ORX_GITHUB_TOKEN`, `ORX_GITHUB_REPO`, `ORX_GITHUB_API_URL`. See
`src/orchestrix/config.py`. Invalid combinations are rejected, e.g. a reclaim grace period that
isn't longer than the heartbeat interval.

`ORX_EXTRA_PLUGINS='["my_module:MyPlugin"]'` loads plugins that aren't packaged with an entry
point (handy while developing one).

## Local infrastructure without Docker Compose

`docker compose up` is all you need. To run the pieces natively instead (macOS shown):

```bash
brew install redis && brew services start redis     # redis://localhost:6379
brew install colima docker docker-compose && colima start   # for integration tests (testcontainers)
docker run -d --name orx-mongo -p 27017:27017 mongo:7            # optional: Mongo storage
docker run -d --name orx-pg -p 5432:5432 -e POSTGRES_USER=orx -e POSTGRES_PASSWORD=orx \
  postgres:16-alpine                                               # optional: SQL on Postgres
uv run orx controller & uv run orx worker --id w1 & uv run orx worker --id w2 &
```

The demo GIF is recorded with [VHS](https://github.com/charmbracelet/vhs): `vhs docs/demo.tape`
with the compose stack running.
