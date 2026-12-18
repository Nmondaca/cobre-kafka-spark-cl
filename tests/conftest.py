"""SparkSession compartida por los tests marcados con @pytest.mark.spark.

Necesita Java 17 o 21. En Windows, Spark además requiere winutils para escribir checkpoints:
correr los tests en Docker (`docker compose --profile tests run --rm tests`), en WSL o en CI.
"""

from __future__ import annotations

import os
import shutil

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("Java no disponible: los tests de Spark se omiten")
    sesion = (
        SparkSession.builder.master("local[2]")
        .appName("tests-mineria")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    sesion.sparkContext.setLogLevel("WARN")
    yield sesion
    sesion.stop()
