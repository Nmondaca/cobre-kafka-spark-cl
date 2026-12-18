"""Parseo y validación con Spark: lo válido se tipa; lo inválido va a la DLQ con su motivo."""

from __future__ import annotations

import json

import pytest
from pyspark.sql import functions as F

from comun.evento import Evento
from simulator.generador import serializar
from streaming.transformaciones import COLUMNAS_VALIDAS, invalidos, parsear, validos
from tests.kafka_simulado import evento, lote_kafka, mensaje

pytestmark = pytest.mark.spark


def _parsear(spark, valores):
    return parsear(lote_kafka(spark, [mensaje(v, 1, i) for i, v in enumerate(valores)]))


def test_evento_valido(spark):
    df = _parsear(spark, [evento("evento-0001", 0, valor=7.31)])
    [fila] = (
        validos(df)
        .select(*COLUMNAS_VALIDAS)
        .withColumn("ts_iso", F.date_format("ts_evento", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
        .collect()
    )
    assert fila.event_id == "evento-0001"
    assert fila.valor == 7.31
    assert fila.ts_iso == "2026-11-03T12:00:00.000Z"
    assert fila.entrega_simulada == "normal"
    assert invalidos(df).count() == 0


@pytest.mark.parametrize(
    "corrupcion", ["json_truncado", "valor_texto", "sin_equipo", "sensor_desconocido"]
)
def test_corrupciones_del_simulador_van_a_la_dlq(spark, corrupcion):
    ev = Evento.model_validate(evento("evento-0001", 0))
    df = _parsear(spark, [serializar(ev, corrupcion).decode()])
    assert validos(df).count() == 0
    [fila] = invalidos(df).collect()
    assert fila.error
    assert fila.kafka_offset == 0


@pytest.mark.parametrize(
    "cambio",
    [
        {"valor": "NaN"},
        {"ts_evento": "2026-11-03T12:00:00"},  # sin zona horaria
        {"equipo_id": "molino 1"},
        {"event_id": "corto"},
    ],
)
def test_reglas_del_esquema(spark, cambio):
    ev = evento("evento-0001", 0)
    ev.update(cambio)
    texto = json.dumps(ev).replace('"NaN"', "NaN")
    df = _parsear(spark, [texto])
    assert validos(df).count() == 0
