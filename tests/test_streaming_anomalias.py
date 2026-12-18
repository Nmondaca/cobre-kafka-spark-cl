"""Detección con estado (applyInPandasWithState) sobre un stream: el estado sobrevive entre
micro-batches y un duplicado del evento anómalo no genera una segunda alerta."""

from __future__ import annotations

import numpy as np
import pytest

from comun.detector import Detector
from streaming.anomalias import detectar_anomalias
from streaming.transformaciones import parsear, validos
from tests.kafka_simulado import FuenteDeArchivos, evento, mensaje

pytestmark = pytest.mark.spark

LIMITES = {("MOLINO-01", "vibracion"): (0.5, 7.1)}


def test_estado_entre_micro_batches_y_duplicados(spark, tmp_path):
    fuente = FuenteDeArchivos(spark, tmp_path / "entrada")
    alertas = detectar_anomalias(validos(parsear(fuente.stream())), Detector(LIMITES))
    consulta = (
        alertas.writeStream.format("memory")
        .queryName("alertas_test")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        normales = np.random.default_rng(1).normal(3.2, 0.3, 60)
        # Lote 1: calentamiento (60 lecturas normales, una cada 5 s)
        fuente.enviar(
            [
                mensaje(evento(f"evento-{i:04d}", i * 5, valor=float(v)), i * 5 + 0.3, i)
                for i, v in enumerate(normales)
            ]
        )
        consulta.processAllAvailable()
        assert spark.table("alertas_test").count() == 0

        # Lote 2: un pico bajo el máximo normal (solo lo ve el z-score, que necesita el
        # estado del lote 1) y su duplicado.
        pico = evento("evento-9999", 305, valor=6.8)
        fuente.enviar([mensaje(pico, 305.3, 100), mensaje(pico, 307, 101, entrega="duplicado")])
        consulta.processAllAvailable()

        [alerta] = spark.table("alertas_test").collect()
        assert alerta.regla == "zscore"
        assert alerta.event_id == "evento-9999"
    finally:
        consulta.stop()
