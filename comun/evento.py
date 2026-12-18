"""Esquema del evento de sensor que comparten el simulador y el pipeline."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

TipoEquipo = Literal["chancador", "molino", "correa", "bomba"]
Sensor = Literal["temperatura", "vibracion", "corriente", "flujo"]


class Evento(BaseModel):
    """Lectura de un sensor. `ts_evento` es cuándo se midió; `ts_envio`, cuándo se publicó."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str = Field(min_length=8, max_length=64)
    equipo_id: str = Field(pattern=r"^[A-Z]+-\d{2}$")
    tipo_equipo: TipoEquipo
    sensor: Sensor
    valor: float
    unidad: str = Field(min_length=1, max_length=8)
    ts_evento: datetime
    ts_envio: datetime

    @field_validator("valor")
    @classmethod
    def _finito(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("valor debe ser finito")
        return v

    @field_validator("ts_evento", "ts_envio")
    @classmethod
    def _con_zona(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("el timestamp debe traer zona horaria (UTC)")
        return v.astimezone(UTC)


def a_iso(ts: datetime) -> str:
    """RFC 3339 con milisegundos y sufijo Z (formato que acepta timestamp_attribute de Pub/Sub)."""
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
