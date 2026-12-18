"""Configuración del job de Spark, leída de variables de entorno (ver .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

import pyspark

# El conector debe calzar con la versión de Spark y su Scala (Spark 4 usa Scala 2.13)
PAQUETE_KAFKA = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


def _env(nombre: str, defecto: str) -> str:
    return os.environ.get(nombre) or defecto


@dataclass(frozen=True)
class Config:
    kafka: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:19092"))
    topico_sensores: str = field(default_factory=lambda: _env("TOPICO_SENSORES", "sensores"))
    topico_alertas: str = field(default_factory=lambda: _env("TOPICO_ALERTAS", "alertas"))
    dsn: str = field(
        default_factory=lambda: _env(
            "TIMESCALE_DSN", "postgresql://mineria:mineria@localhost:5432/mineria"
        )
    )
    checkpoints: str = field(default_factory=lambda: _env("CHECKPOINTS_DIR", "data/checkpoints"))
    ventana_s: int = field(default_factory=lambda: int(_env("VENTANA_S", "60")))
    # Watermark: cuánto se espera a los eventos atrasados. En modo append, cada ventana se
    # escribe una sola vez, cuando el watermark la cierra: la latencia del agregado es
    # ventana + tolerancia (y un trigger).
    tolerancia: str = field(default_factory=lambda: _env("TOLERANCIA", "5 minutes"))
    # La deduplicación de alertas recuerda cada event_id mientras no lo pase el watermark
    tolerancia_dedup: str = field(default_factory=lambda: _env("TOLERANCIA_DEDUP", "10 minutes"))
    umbral_z: float = field(default_factory=lambda: float(_env("UMBRAL_Z", "5.0")))
    trigger_s: int = field(default_factory=lambda: int(_env("TRIGGER_S", "10")))
    max_offsets_por_trigger: int = field(
        default_factory=lambda: int(_env("MAX_OFFSETS_POR_TRIGGER", "50000"))
    )
    catalogo: str | None = field(default_factory=lambda: os.environ.get("CATALOGO"))
