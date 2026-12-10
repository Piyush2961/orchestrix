# Integration tests

Marked `@pytest.mark.integration`; they need a real Redis. The `redis_url` fixture uses
`ORX_TEST_REDIS_URL` if set, otherwise starts `redis:7-alpine` with testcontainers (Docker or
Colima). Without either, these tests are skipped.

```bash
uv run pytest -m integration                                     # testcontainers
ORX_TEST_REDIS_URL=redis://localhost:6379/15 uv run pytest -m integration   # existing Redis
uv run pytest -m "not integration"                               # unit tests only
```
