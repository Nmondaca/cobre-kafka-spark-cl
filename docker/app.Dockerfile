# Imagen liviana (sin Java) para el simulador, el notificador y la carga del precio del cobre
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
# Solo las dependencias base (sin pyspark ni pandas)
RUN uv sync --locked --no-dev --no-default-groups --no-install-project

COPY comun ./comun
COPY simulator ./simulator
COPY notifier ./notifier
COPY scripts ./scripts

RUN useradd --create-home --uid 1000 mineria
USER mineria
CMD ["python", "-m", "simulator.main", "--help"]
