"""Detección de anomalías con estado por (equipo_id, sensor) usando applyInPandasWithState.

Spark agrupa cada micro-batch por clave y llama a la función con las filas nuevas de esa clave y
su GroupState (media y varianza EWMA, hora de la última alerta). La lógica de las reglas es la de
comun/detector.py, la misma que en P2.

Orden: dentro de un micro-batch las filas se procesan por hora de llegada (timestamp de Kafka),
como lo haría un consumidor; entre micro-batches el orden lo da Kafka por partición.
"""

from __future__ import annotations

from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from comun.detector import Detector

ESQUEMA_ALERTA = (
    "alerta_id string, ts timestamp, ts_deteccion timestamp, equipo_id string, sensor string, "
    "valor double, regla string, severidad string, zscore double, limite double, event_id string"
)
ESQUEMA_ESTADO = "n long, media double, var double, ultima_alerta double"
COLUMNAS_ALERTA = [c.split()[0] for c in ESQUEMA_ALERTA.split(", ")]


def _iso(ts: pd.Timestamp) -> str:
    ts = pd.Timestamp(ts)
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def funcion_de_estado(detector: Detector):
    def detectar(
        clave: tuple, lotes: Iterator[pd.DataFrame], estado: GroupState
    ) -> Iterator[pd.DataFrame]:
        equipo_id, sensor = clave
        st = None
        if estado.exists:
            n, media, var, ultima = estado.get
            st = {"n": n, "media": media, "var": var, "ultima_alerta": ultima}

        filas = pd.concat(list(lotes), ignore_index=True).sort_values(["ts_llegada", "ts_evento"])
        alertas = []
        for event_id, valor, ts_evento in filas[["event_id", "valor", "ts_evento"]].itertuples(
            index=False
        ):
            fila = {
                "event_id": event_id,
                "equipo_id": equipo_id,
                "sensor": sensor,
                "valor": float(valor),
                "ts_evento": _iso(ts_evento),
            }
            st, alerta = detector.evaluar(st, fila)
            if alerta:
                alertas.append(alerta)

        if st is not None:
            estado.update((st["n"], st["media"], st["var"], st["ultima_alerta"]))
        if alertas:
            df = pd.DataFrame(alertas, columns=COLUMNAS_ALERTA)
            for col in ("ts", "ts_deteccion"):
                df[col] = pd.to_datetime(df[col], utc=True)
            yield df

    return detectar


def detectar_anomalias(
    eventos: DataFrame, detector: Detector, tolerancia_dedup: str = "10 minutes"
) -> DataFrame:
    """Dedup por event_id y luego reglas con estado.

    Spark permite un operador con estado *antes* de applyInPandasWithState en modo append (no
    después). La dedup descarta los eventos más atrasados que el watermark, así que esos no se
    evalúan; con `tolerancia_dedup` de 10 min eso solo afecta a los muy tardíos del simulador.
    """
    return (
        eventos.withWatermark("ts_evento", tolerancia_dedup)
        .dropDuplicatesWithinWatermark(["event_id"])
        .select("event_id", "equipo_id", "sensor", "valor", "ts_evento", "ts_llegada")
        .groupBy("equipo_id", "sensor")
        .applyInPandasWithState(
            funcion_de_estado(detector),
            outputStructType=ESQUEMA_ALERTA,
            stateStructType=ESQUEMA_ESTADO,
            outputMode="append",
            timeoutConf=GroupStateTimeout.NoTimeout,
        )
    )
