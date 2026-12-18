"""Job de Spark Structured Streaming: tres consultas sobre el mismo tópico de Kafka.

    Kafka "sensores" ─┬─► Q1 raw:      parseo → raw_eventos + eventos_invalidos (sin estado)
                      ├─► Q2 ventanas: parseo → dedup → ventana 1 min (append) → agg_sensores_1min
                      └─► Q3 alertas:  parseo → dedup → reglas con estado → alertas + tópico alertas

¿Por qué tres consultas y no una? Spark no permite encadenar operadores con estado en modo
update, y applyInPandasWithState no puede ir seguido de otro operador con estado. La guía de
Spark recomienda partir la consulta, con un operador con estado por consulta (o dos, en append)
y exactly-once de punta a punta en cada una. Cada consulta tiene su propio checkpoint, así que
se recuperan por separado.

    python -m streaming.app      (en Docker: servicio `spark` de docker-compose.yaml)

El conector de Kafka se descarga de Maven al crear la sesión (spark.jars.packages).
"""

from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession

from comun.catalogo import RUTA_CATALOGO, cargar_catalogo
from comun.detector import Detector, limites_desde_catalogo
from streaming.anomalias import detectar_anomalias
from streaming.config import PAQUETE_KAFKA, Config
from streaming.salidas import escritor_agregados, escritor_alertas, escritor_raw
from streaming.transformaciones import agregar_por_ventana, parsear, validos

log = logging.getLogger("streaming")


def sesion(nombre: str = "mineria-streaming") -> SparkSession:
    builder = SparkSession.builder.appName(nombre)
    # Caché de los jars descargados de Maven (en Docker, un volumen: no se bajan en cada inicio)
    if os.environ.get("SPARK_IVY_DIR"):
        builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    return (
        builder.config("spark.jars.packages", PAQUETE_KAFKA)
        .config("spark.sql.session.timeZone", "UTC")
        # Pocas particiones: el volumen es chico y cada partición de shuffle es una tarea
        .config("spark.sql.shuffle.partitions", "4")
        # RocksDB guarda el estado fuera del heap de la JVM (menos presión de memoria y de GC)
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.sql.streaming.metricsEnabled", "true")
        .getOrCreate()
    )


def leer_kafka(spark: SparkSession, cfg: Config) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka)
        .option("subscribe", cfg.topico_sensores)
        # Primera ejecución: todo lo retenido en el tópico. Después manda el checkpoint.
        .option("startingOffsets", "earliest")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", cfg.max_offsets_por_trigger)
        # Si la retención borra offsets que el checkpoint aún no procesó, seguir (y avisar)
        .option("failOnDataLoss", "false")
        .load()
    )


def iniciar(spark: SparkSession, cfg: Config):
    catalogo = cargar_catalogo(cfg.catalogo or RUTA_CATALOGO)
    detector = Detector(limites_desde_catalogo(catalogo), umbral_z=cfg.umbral_z)
    trigger = {"processingTime": f"{cfg.trigger_s} seconds"}

    parseado = parsear(leer_kafka(spark, cfg))
    eventos = validos(parseado)

    q_raw = (
        parseado.writeStream.queryName("raw")
        .foreachBatch(escritor_raw(cfg.dsn))
        .option("checkpointLocation", f"{cfg.checkpoints}/raw")
        .trigger(**trigger)
        .start()
    )
    q_ventanas = (
        agregar_por_ventana(eventos, cfg.ventana_s, cfg.tolerancia)
        .writeStream.queryName("ventanas")
        .outputMode("append")
        .foreachBatch(escritor_agregados(cfg.dsn))
        .option("checkpointLocation", f"{cfg.checkpoints}/ventanas")
        .trigger(**trigger)
        .start()
    )
    q_alertas = (
        detectar_anomalias(eventos, detector, cfg.tolerancia_dedup)
        .writeStream.queryName("alertas")
        .outputMode("append")
        .foreachBatch(escritor_alertas(cfg.dsn, cfg.kafka, cfg.topico_alertas))
        .option("checkpointLocation", f"{cfg.checkpoints}/alertas")
        .trigger(**trigger)
        .start()
    )
    return [q_raw, q_ventanas, q_alertas]


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    cfg = Config()
    spark = sesion()
    spark.sparkContext.setLogLevel("WARN")
    consultas = iniciar(spark, cfg)
    log.info("Consultas activas: %s", [q.name for q in consultas])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
