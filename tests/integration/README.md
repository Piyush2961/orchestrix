# Integration tests

Marked `@pytest.mark.integration`; they need a real Redis. The `redis_url` fixture uses
`ORX_TEST_REDIS_URL` if set, otherwise starts `redis:7-alpine` with testcontainers (Docker or
Colima). Without either, these tests are skipped.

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

The distributed and chaos tests also start a controller (`controller` fixture), on a free port
with logs in `tmp_path/controller-N.log`.
