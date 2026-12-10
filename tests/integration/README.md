# Integration tests

Marked `@pytest.mark.integration`; they need a real Redis, and the storage tests a real MongoDB
and PostgreSQL. Each fixture uses `ORX_TEST_REDIS_URL` / `ORX_TEST_MONGO_URL` /
`ORX_TEST_POSTGRES_URL` if set, otherwise starts `redis:7-alpine` / `mongo:7` /
`postgres:16-alpine` with testcontainers (Docker or Colima). Without either, those tests are
skipped. Every test gets its own Redis key prefix, Mongo database and Postgres database.

```bash
uv run pytest -m integration                                     # testcontainers
ORX_TEST_REDIS_URL=redis://localhost:6379/15 uv run pytest -m integration   # existing Redis
uv run pytest -m "not integration"                               # unit tests only
```

What they cover:

- `test_redis_queue.py`: the `RedisStreamsQueue` operations (delivery, tags, dead letters,
  results cursor, delayed retries, lease renewal, `XAUTOCLAIM` reclaiming, heartbeats).
- `test_distributed_run.py`: two real `orx worker` processes split a 20-task suite; a hanging
  task is killed at its timeout; workers exit cleanly on SIGTERM.
- `test_chaos.py`: SIGKILL a worker mid-task, and the other worker reclaims and finishes it; a
  timed-out task is retried with backoff and passes; `orx workers` tracks heartbeats.
  Workers here use short liveness timings (`FAST_WORKER_ENV` in `conftest.py`).
- `test_controller.py`: a real `orx controller` process plus workers: `orx run -d` returns a run
  id and `orx status` shows live progress; `orx run` follows and exits `1` on a failure; a
  controller killed mid-run resumes the run on restart; `orx cancel` skips queued tasks; an
  unreachable controller exits `2`.
- `test_run_store.py`: `RedisRunStore` save/get/recent/active and expiry pruning.
- `test_storage.py`: Alembic migrations on PostgreSQL match the models; upserts, flaky
  detection (window function) and benchmark trends on PostgreSQL; Mongo keeps each attempt once,
  chunks logs and finds them by task id or name; end to end, a controller backed by Postgres and
  Mongo runs a suite with a timed-out-then-passed task, and `orx history`, `orx attempts` and
  `orx logs` find it in both stores.

The distributed and chaos tests also start a controller (`controller` fixture), on a free port
with logs in `tmp_path/controller-N.log`, storing runs in a SQLite file under `tmp_path`.
