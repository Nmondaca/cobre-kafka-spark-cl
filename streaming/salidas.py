"""Escritura de cada micro-batch (foreachBatch) en TimescaleDB y en Kafka.

Spark garantiza que, si un micro-batch falla, se reprocesa el mismo rango de offsets. Para que
eso no duplique datos, todas las escrituras en la base son idempotentes:

- raw_eventos:       INSERT ... ON CONFLICT (event_id, ts_evento) DO NOTHING → deduplica en el
                     destino, sin estado en Spark y sin límite de atraso.
- eventos_invalidos: ON CONFLICT (kafka_particion, kafka_offset) DO NOTHING.
- agg_sensores_1min: UPSERT por (ventana_inicio, equipo_id, sensor).
- alertas:           ON CONFLICT (alerta_id, ts) DO NOTHING (alerta_id es determinista).

La publicación al tópico de alertas es at-least-once: un reintento puede repetir una alerta, y
el notificador lo absorbe con su ventana de silencio.

Los micro-batches de este proyecto son chicos (cientos o miles de filas), así que se recogen en
el driver y se insertan con psycopg. Con más volumen convendría JDBC a una tabla de staging y
un MERGE en la base.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.transformaciones import COLUMNAS_VALIDAS, invalidos, validos

log = logging.getLogger(__name__)

FORMATO_ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

SQL_RAW = """
insert into raw_eventos (event_id, equipo_id, tipo_equipo, sensor, valor, unidad, ts_evento,
    ts_envio, ts_llegada, etiqueta_anomalia, anomalia_id, entrega_simulada)
values (%s, %s, %s, %s, %s, %s, %s::timestamptz, %s::timestamptz, %s::timestamptz, %s, %s, %s)
on conflict (event_id, ts_evento) do nothing
"""
SQL_INVALIDOS = """
insert into eventos_invalidos (payload, atributos, error, kafka_particion, kafka_offset,
    ts_llegada)
values (%s, %s::jsonb, %s, %s, %s, %s::timestamptz)
on conflict (kafka_particion, kafka_offset) do nothing
"""
SQL_AGG = """
insert into agg_sensores_1min (ventana_inicio, ventana_fin, equipo_id, sensor, n_eventos,
    promedio, minimo, maximo, n_tardios, lote_spark)
values (%s::timestamptz, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s, %s)
on conflict (ventana_inicio, equipo_id, sensor) do update set
    n_eventos = excluded.n_eventos, promedio = excluded.promedio, minimo = excluded.minimo,
    maximo = excluded.maximo, n_tardios = excluded.n_tardios, lote_spark = excluded.lote_spark,
    actualizado_en = now()
"""
SQL_ALERTAS = """
insert into alertas (alerta_id, ts, ts_deteccion, equipo_id, sensor, valor, regla, severidad,
    zscore, limite, event_id)
values (%s, %s::timestamptz, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s, %s)
on conflict (alerta_id, ts) do nothing
"""


def _como_texto(df: DataFrame) -> DataFrame:
    """Timestamps a ISO 8601 con zona: psycopg los pasa tal cual y Postgres los convierte."""
    return df.select(
        *[
            F.date_format(c, FORMATO_ISO).alias(c) if t == "timestamp" else F.col(c)
            for c, t in df.dtypes
        ]
    )


def _insertar(dsn: str, sql: str, filas: Iterable[tuple]) -> int:
    filas = list(filas)
    if not filas:
        return 0
    with psycopg.connect(dsn) as conexion, conexion.cursor() as cursor:
        cursor.executemany(sql, filas)
    return len(filas)


def escritor_raw(dsn: str):
    def escribir(lote: DataFrame, lote_id: int) -> None:
        lote.persist()
        try:
            n_ok = _insertar(
                dsn, SQL_RAW, _como_texto(validos(lote).select(*COLUMNAS_VALIDAS)).collect()
            )
            n_mal = _insertar(dsn, SQL_INVALIDOS, _como_texto(invalidos(lote)).collect())
            log.info("raw lote %d: %d válidos, %d a la DLQ", lote_id, n_ok, n_mal)
        finally:
            lote.unpersist()

    return escribir


def escritor_agregados(dsn: str):
    def escribir(lote: DataFrame, lote_id: int) -> None:
        filas = [(*f, lote_id) for f in _como_texto(lote).collect()]
        log.info("agg lote %d: %d ventanas cerradas", lote_id, _insertar(dsn, SQL_AGG, filas))

    return escribir


def escritor_alertas(dsn: str, kafka: str, topico: str):
    def escribir(lote: DataFrame, lote_id: int) -> None:
        lote.persist()
        try:
            n = _insertar(dsn, SQL_ALERTAS, _como_texto(lote).collect())
            if n:
                (
                    _como_texto(lote)
                    .select(
                        F.col("equipo_id").alias("key"),
                        F.to_json(F.struct(*lote.columns)).alias("value"),
                    )
                    .write.format("kafka")
                    .option("kafka.bootstrap.servers", kafka)
                    .option("topic", topico)
                    .save()
                )
            log.info("alertas lote %d: %d", lote_id, n)
        finally:
            lote.unpersist()

    return escribir
