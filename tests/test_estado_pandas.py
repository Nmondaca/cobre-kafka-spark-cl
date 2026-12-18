"""La función de applyInPandasWithState, probada sin JVM con un GroupState falso.

Cubre lo que el test de Spark no aísla: que el estado se guarda y se recupera como tupla con el
orden de ESQUEMA_ESTADO, que las filas se evalúan por hora de llegada y que el DataFrame de
salida trae exactamente las columnas de ESQUEMA_ALERTA.
"""

from __future__ import annotations

from datetime import timedelta

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark")

from comun.detector import Detector
from streaming.anomalias import COLUMNAS_ALERTA, ESQUEMA_ESTADO, funcion_de_estado
from tests.utilidades import BASE

LIMITES = {("MOLINO-01", "vibracion"): (0.5, 7.1)}
CLAVE = ("MOLINO-01", "vibracion")


class EstadoFalso:
    """Imita lo que usa la función de GroupState: exists, get y update."""

    def __init__(self, valor: tuple | None = None):
        self.valor = valor

    @property
    def exists(self) -> bool:
        return self.valor is not None

    @property
    def get(self) -> tuple:
        return self.valor

    def update(self, valor: tuple) -> None:
        assert len(valor) == len(ESQUEMA_ESTADO.split(", "))
        self.valor = valor


def _lote(valores, desde=0, paso_s=5.0, llegada_inversa=False) -> pd.DataFrame:
    n = len(valores)
    ts = [BASE + timedelta(seconds=(desde + i) * paso_s) for i in range(n)]
    llegada = [t + timedelta(seconds=0.3) for t in ts]
    if llegada_inversa:
        llegada = llegada[::-1]
    return pd.DataFrame(
        {
            "event_id": [f"evento-{desde + i:05d}" for i in range(n)],
            "valor": valores,
            # Spark entrega los timestamps sin zona, en la zona de la sesión (UTC)
            "ts_evento": pd.to_datetime(ts).tz_localize(None),
            "ts_llegada": pd.to_datetime(llegada).tz_localize(None),
        }
    )


def _correr(funcion, estado, lote) -> list[pd.DataFrame]:
    return list(funcion(CLAVE, iter([lote]), estado))


def test_estado_persiste_entre_micro_batches_y_salida_con_esquema():
    funcion = funcion_de_estado(Detector(LIMITES, umbral_z=5.0))
    estado = EstadoFalso()
    normales = list(np.random.default_rng(1).normal(3.2, 0.3, 60))

    assert _correr(funcion, estado, _lote(normales)) == []
    assert estado.exists and estado.get[0] == 60

    # El pico solo es anómalo con la media y la varianza guardadas en el lote anterior
    [salida] = _correr(funcion, estado, _lote([6.8], desde=60))
    assert list(salida.columns) == COLUMNAS_ALERTA
    assert salida.loc[0, "regla"] == "zscore"
    assert salida.loc[0, "event_id"] == "evento-00060"
    assert str(salida["ts"].dt.tz) == "UTC"
    assert salida.loc[0, "ts"] == pd.Timestamp(BASE) + timedelta(seconds=300)
    assert estado.get[0] == 61 and estado.get[3] is not None


def test_filas_se_evaluan_por_hora_de_llegada():
    """Con llegada inversa, la última en llegar (la primera en ts_evento) es la evaluada al final.

    El umbral solo alerta la primera vez dentro del enfriamiento: la alerta corresponde al evento
    que llegó primero, no al de menor ts_evento.
    """
    funcion = funcion_de_estado(Detector(LIMITES, enfriamiento_s=60.0))
    [salida] = _correr(funcion, EstadoFalso(), _lote([8.0, 8.0, 8.0], llegada_inversa=True))
    assert list(salida["event_id"]) == ["evento-00002"]


def test_detencion_no_avanza_el_estado():
    funcion = funcion_de_estado(Detector(LIMITES))
    estado = EstadoFalso()
    # Bajo min_normal: equipo detenido, el detector devuelve el estado inicial sin cambios
    assert _correr(funcion, estado, _lote([0.1, 0.1])) == []
    assert estado.get[0] == 0
