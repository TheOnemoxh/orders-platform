# syntax=docker/dockerfile:1.7
# One image recipe for every Python service: docker build --build-arg SERVICE=order .
FROM python:3.15-slim AS build
RUN --mount=type=cache,target=/root/.cache/pip pip install "uv>=0.11,<0.12"
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
ARG SERVICE
COPY pyproject.toml uv.lock ./
COPY libs libs
COPY services services
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --package "${SERVICE}-service"

FROM python:3.15-slim
ARG SERVICE
RUN useradd --system --uid 10001 --no-create-home app
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    APP_MODULE=${SERVICE}_service.main:app
USER 10001
EXPOSE 8000
# Ready means database, broker and consumer are all fine (not just "the process is up").
# python -S skips site-packages, so the probe starts in a fraction of the time and memory.
HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=3 \
  CMD ["python", "-S", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2)"]
CMD ["sh", "-c", "exec uvicorn \"$APP_MODULE\" --host 0.0.0.0 --port 8000 --proxy-headers --no-access-log"]
