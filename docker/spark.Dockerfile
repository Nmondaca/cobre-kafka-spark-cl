# Spark 4.3 en modo local dentro de un contenedor: Java 21 (Temurin) + Python 3.12 con pyspark.
# pyspark desde PyPI trae los jars de Spark; no hace falta una distribución aparte.
FROM eclipse-temurin:21-jre-noble

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    TZ=UTC \
    SPARK_IVY_DIR=/ivy

WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
# uv instala Python 3.12 (la imagen base no lo trae) y las dependencias con pyspark
RUN uv sync --locked --no-install-project

COPY comun ./comun
COPY simulator ./simulator
COPY streaming ./streaming
COPY scripts ./scripts
COPY tests ./tests

RUN useradd --create-home --uid 1001 spark \
    && mkdir -p /data/checkpoints /ivy \
    && chown -R spark /data /ivy /home/spark
USER spark

# 4040: interfaz web de Spark (consultas de streaming, micro-batches, estado)
EXPOSE 4040
CMD ["python", "-m", "streaming.app"]
