"""Transformaciones del stream: parseo y validación, y agregación por ventanas.

Todas reciben y devuelven DataFrames, sin depender de que el origen sea Kafka: los tests las
alimentan con DataFrames que imitan las columnas del conector de Kafka
(value, headers, timestamp, partition, offset).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

ESQUEMA_EVENTO = StructType(
    [
        StructField("event_id", StringType()),
        StructField("equipo_id", StringType()),
        StructField("tipo_equipo", StringType()),
        StructField("sensor", StringType()),
        StructField("valor", DoubleType()),
        StructField("unidad", StringType()),
        StructField("ts_evento", TimestampType()),
        StructField("ts_envio", TimestampType()),
    ]
)
TIPOS_EQUIPO = ["chancador", "molino", "correa", "bomba"]
SENSORES = ["temperatura", "vibracion", "corriente", "flujo"]
# El timestamp debe traer zona horaria (Z o ±hh:mm), como exige el esquema de pydantic en P2
CON_ZONA = r"(Z|[+-]\d{2}:\d{2})$"

COLUMNAS_VALIDAS = [
    "event_id",
    "equipo_id",
    "tipo_equipo",
    "sensor",
    "valor",
    "unidad",
    "ts_evento",
    "ts_envio",
    "ts_llegada",
    "etiqueta_anomalia",
    "anomalia_id",
    "entrega_simulada",
]


def _headers_a_mapa(headers: Column) -> Column:
    """array<struct<key, value: binary>> de Kafka → map<string, string>."""
    pares = F.transform(
        headers, lambda h: F.struct(h["key"].alias("key"), h["value"].cast("string").alias("value"))
    )
    return F.coalesce(F.map_from_entries(pares), F.create_map().cast("map<string,string>"))


def _reglas(ev: Column, payload: Column) -> list[tuple[Column, str]]:
    """(condición que debe cumplirse, mensaje si no se cumple). Las condiciones nulas fallan."""
    return [
        (ev.isNotNull() & ev["event_id"].isNotNull(), "JSON inválido o sin event_id"),
        (F.length(ev["event_id"]).between(8, 64), "event_id: largo fuera de 8..64"),
        (ev["equipo_id"].rlike(r"^[A-Z]+-\d{2}$"), "equipo_id: formato inválido"),
        (ev["tipo_equipo"].isin(TIPOS_EQUIPO), "tipo_equipo: valor desconocido"),
        (ev["sensor"].isin(SENSORES), "sensor: valor desconocido"),
        (
            ev["valor"].isNotNull()
            & ~F.isnan(ev["valor"])
            & (F.abs(ev["valor"]) < F.lit(float("inf"))),
            "valor: no es un número finito",
        ),
        (ev["unidad"].isNotNull() & (F.length(ev["unidad"]) <= 8), "unidad: falta o es larga"),
        (
            ev["ts_evento"].isNotNull() & F.get_json_object(payload, "$.ts_evento").rlike(CON_ZONA),
            "ts_evento: falta o no trae zona horaria",
        ),
        (
            ev["ts_envio"].isNotNull() & F.get_json_object(payload, "$.ts_envio").rlike(CON_ZONA),
            "ts_envio: falta o no trae zona horaria",
        ),
    ]


def parsear(kafka: DataFrame) -> DataFrame:
    """Columnas del conector de Kafka → evento tipado + columna `error` ('' si es válido)."""
    df = kafka.select(
        F.col("value").cast("string").alias("payload"),
        _headers_a_mapa(F.col("headers")).alias("atributos"),
        F.col("timestamp").alias("ts_llegada"),
        F.col("partition").alias("kafka_particion"),
        F.col("offset").alias("kafka_offset"),
    ).withColumn("ev", F.from_json("payload", ESQUEMA_EVENTO, {"mode": "PERMISSIVE"}))
    errores = [
        F.when(~F.coalesce(cond, F.lit(False)), F.lit(msg))
        for cond, msg in _reglas(F.col("ev"), F.col("payload"))
    ]
    return df.withColumn("error", F.concat_ws("; ", *errores))


def validos(parseado: DataFrame) -> DataFrame:
    return parseado.filter(F.col("error") == "").select(
        "ev.*",
        "ts_llegada",
        F.col("atributos")["anomalia_inyectada"].alias("etiqueta_anomalia"),
        F.col("atributos")["anomalia_id"].alias("anomalia_id"),
        F.col("atributos")["entrega"].alias("entrega_simulada"),
    )


def invalidos(parseado: DataFrame) -> DataFrame:
    return parseado.filter(F.col("error") != "").select(
        F.substring("payload", 1, 10_000).alias("payload"),
        F.to_json("atributos").alias("atributos"),
        "error",
        "kafka_particion",
        "kafka_offset",
        "ts_llegada",
    )


def fin_de_ventana(ts: Column, ventana_s: int) -> Column:
    """Fin de la ventana fija que contiene `ts` (para marcar tardíos fila a fila)."""
    segundos = F.unix_micros(ts) / 1_000_000
    return F.timestamp_seconds((F.floor(segundos / ventana_s) + 1) * ventana_s)


def agregar_por_ventana(
    eventos: DataFrame,
    ventana_s: int = 60,
    tolerancia: str = "5 minutes",
) -> DataFrame:
    """Ventanas fijas por equipo y sensor, en tiempo de evento, para modo append.

    Una sola consulta con dos operadores con estado, que Spark permite solo en modo append:
    1. dropDuplicatesWithinWatermark(event_id): un duplicado se cuenta una vez.
    2. groupBy(window(ts_evento)): la ventana se emite una vez, cuando el watermark
       (máximo ts_evento visto − tolerancia) pasa su fin. Los eventos que llegan antes de eso,
       aunque vengan atrasados, entran en su ventana; los posteriores se descartan.

    A diferencia de Beam (P2), no hay paneles ON_TIME y LATE: el resultado es único y final, a
    cambio de esperar la tolerancia completa. `n_tardios` cuenta los eventos que llegaron
    (timestamp de Kafka) después del fin de su ventana.
    """
    return (
        eventos.withWatermark("ts_evento", tolerancia)
        .dropDuplicatesWithinWatermark(["event_id"])
        .withColumn("tardio", (F.col("ts_llegada") > fin_de_ventana(F.col("ts_evento"), ventana_s)))
        .groupBy(F.window("ts_evento", f"{ventana_s} seconds").alias("v"), "equipo_id", "sensor")
        .agg(
            F.count("*").alias("n_eventos"),
            F.avg("valor").alias("promedio"),
            F.min("valor").alias("minimo"),
            F.max("valor").alias("maximo"),
            F.sum(F.col("tardio").cast("int")).alias("n_tardios"),
        )
        .select(
            F.col("v.start").alias("ventana_inicio"),
            F.col("v.end").alias("ventana_fin"),
            "equipo_id",
            "sensor",
            "n_eventos",
            "promedio",
            "minimo",
            "maximo",
            "n_tardios",
        )
    )
