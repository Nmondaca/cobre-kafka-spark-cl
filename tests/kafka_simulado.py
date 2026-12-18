"""Ayudas para imitar las columnas del conector de Kafka sin un broker.

El conector entrega value (binary), headers (array<struct<key, value: binary>>), timestamp,
partition y offset. Los tests escriben "mensajes" en archivos JSON y los leen como stream con
la misma forma, así se puede controlar el orden de llegada y el avance del watermark.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from tests.utilidades import evento, iso

ESQUEMA_ARCHIVO = StructType(
    [
        StructField("value", StringType()),
        StructField("llegada", StringType()),
        StructField("offset", LongType()),
        StructField("entrega", StringType()),
    ]
)
TIPO_HEADERS = "array<struct<key:string,value:binary>>"


def mensaje(ev: dict | str, llegada_s: float, offset: int, entrega: str = "normal") -> dict:
    valor = ev if isinstance(ev, str) else json.dumps(ev)
    return {"value": valor, "llegada": iso(llegada_s), "offset": offset, "entrega": entrega}


def como_kafka(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("value").cast("binary").alias("value"),
        F.array(
            F.struct(F.lit("entrega").alias("key"), F.col("entrega").cast("binary").alias("value"))
        )
        .cast(TIPO_HEADERS)
        .alias("headers"),
        F.to_timestamp("llegada").alias("timestamp"),
        F.lit(0).alias("partition"),
        F.col("offset"),
    )


def lote_kafka(spark: SparkSession, mensajes: list[dict]) -> DataFrame:
    return como_kafka(spark.createDataFrame(mensajes, ESQUEMA_ARCHIVO))


class FuenteDeArchivos:
    """Directorio que Spark lee como stream; cada `enviar` agrega un archivo (un micro-batch)."""

    def __init__(self, spark: SparkSession, directorio: Path):
        self.spark = spark
        self.directorio = directorio
        self.directorio.mkdir(parents=True, exist_ok=True)

    def enviar(self, mensajes: list[dict]) -> None:
        temporal = self.directorio / f".{uuid.uuid4().hex}.tmp"
        temporal.write_text("\n".join(json.dumps(m) for m in mensajes), encoding="utf-8")
        temporal.rename(self.directorio / f"{uuid.uuid4().hex}.json")  # aparición atómica

    def stream(self) -> DataFrame:
        crudo = (
            self.spark.readStream.schema(ESQUEMA_ARCHIVO)
            .option("maxFilesPerTrigger", 1)
            .json(str(self.directorio))
        )
        return como_kafka(crudo)


__all__ = ["FuenteDeArchivos", "evento", "lote_kafka", "mensaje"]
