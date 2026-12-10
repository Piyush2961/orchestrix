# syntax=docker/dockerfile:1
#
# One Dockerfile, two images:
#   docker build --target controller -t orchestrix-controller .
#   docker build --target worker     -t orchestrix-worker .
#
# Both are multi-stage: uv resolves the locked dependencies into /app/.venv in a build stage,
# and only that virtualenv (no uv, no compilers, no caches) is copied into a slim runtime
# that runs as an unprivileged user.

ARG PYTHON_IMAGE=python:3.12-slim-bookworm

# --------------------------------------------------------------------------- build
FROM ghcr.io/astral-sh/uv:0.11 AS uv

FROM ${PYTHON_IMAGE} AS build-base
COPY --from=uv /uv /usr/local/bin/uv
# No cache mounts: the file also builds with the classic (non-BuildKit) builder that some CI
# agents still use. Layer caching still skips the dependency install when only src changes.
ENV UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3.12
WORKDIR /app

FROM build-base AS build-controller
COPY pyproject.toml uv.lock README.md ./
# Dependencies first, in their own layer: source edits don't re-download them.
RUN uv sync --locked --no-dev --no-install-project --no-editable
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM build-base AS build-worker
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --no-install-project --no-editable --extra onnx
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --extra onnx

# --------------------------------------------------------------------------- runtime
FROM ${PYTHON_IMAGE} AS runtime
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN groupadd --system --gid 10001 orx \
    && useradd --system --uid 10001 --gid orx --home-dir /home/orx --create-home orx
WORKDIR /app

FROM runtime AS controller
COPY --from=build-controller /app/.venv /app/.venv
# Default SQL store; compose points ORX_SQL_URL at Postgres instead.
RUN mkdir -p /data && chown orx:orx /data
ENV ORX_SQL_URL=sqlite:////data/orchestrix.db
USER orx
EXPOSE 8000
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=10 \
    CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"]
CMD ["orx", "controller", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS worker
COPY --from=build-worker /app/.venv /app/.venv
# Tasks run with the worker's working directory as their workdir, so ship the examples
# (suites reference examples/models/*.onnx by relative path).
COPY --chown=orx:orx examples ./examples
USER orx
# Healthy while Redis answers; the controller tracks liveness itself via heartbeats.
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=5 \
    CMD ["python", "-c", "import os, redis; redis.Redis.from_url(os.environ.get('ORX_REDIS_URL', 'redis://localhost:6379/0')).ping()"]
CMD ["orx", "worker", "--auto-tags"]
