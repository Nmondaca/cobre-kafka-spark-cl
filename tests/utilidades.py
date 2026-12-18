"""Ayudas para construir eventos de prueba."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

BASE = datetime(2026, 11, 3, 12, 0, 0, tzinfo=UTC)


def iso(segundos: float) -> str:
    """Instante BASE + segundos en el formato del simulador."""
    ts = BASE + timedelta(seconds=segundos)
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def evento(event_id: str, segundos: float, valor: float = 1.0, **cambios) -> dict:
    ev = {
        "event_id": event_id,
        "equipo_id": "MOLINO-01",
        "tipo_equipo": "molino",
        "sensor": "vibracion",
        "valor": valor,
        "unidad": "mm/s",
        "ts_evento": iso(segundos),
        "ts_envio": iso(segundos + 0.5),
    }
    ev.update(cambios)
    return ev


def sobre(ev: dict, **atributos) -> tuple[bytes, dict[str, str]]:
    return json.dumps(ev).encode("utf-8"), {"ts_evento": ev.get("ts_evento", ""), **atributos}
