"""Reglas de detección de anomalías por equipo y sensor, sin dependencias de Spark.

Es la misma lógica que P2 (Beam): umbral fijo y z-score móvil con EWMA. Aquí la usa la función
de `applyInPandasWithState` (streaming/anomalias.py) y scripts/evaluar_deteccion.py.

Reglas, en orden de prioridad:
1. umbral: valor > max_normal del catálogo. Severidad alta si lo supera en más de 15 %.
2. zscore: (valor − media) / desviación > umbral_z, después de `calentamiento` lecturas. Solo
   hacia arriba: interesan la sobretemperatura, la sobrevibración y la sobrecorriente.

Las lecturas bajo min_normal se interpretan como equipo detenido: no alertan ni actualizan la
media, para que el reinicio no parezca un salto anómalo.
"""

from __future__ import annotations

import hashlib
import math
from datetime import UTC, datetime

from comun.catalogo import Catalogo
from comun.evento import a_iso


def limites_desde_catalogo(catalogo: Catalogo) -> dict[tuple[str, str], tuple[float, float]]:
    return {
        (e.equipo_id, s): (r.min_normal, r.max_normal)
        for e in catalogo.equipos
        for s, r in e.sensores.items()
    }


def estado_inicial() -> dict:
    return {"n": 0, "media": 0.0, "var": 0.0, "ultima_alerta": None}


class Detector:
    """`evaluar(estado, fila)` devuelve (estado nuevo, alerta o None).

    `fila` necesita event_id, equipo_id, sensor, valor y ts_evento (ISO 8601 con zona).
    """

    def __init__(
        self,
        limites: dict[tuple[str, str], tuple[float, float]],
        umbral_z: float = 5.0,
        alfa: float = 0.02,
        calentamiento: int = 30,
        enfriamiento_s: float = 60.0,
    ):
        self.limites = limites
        self.umbral_z = umbral_z
        self.alfa = alfa
        self.calentamiento = calentamiento
        self.enfriamiento_s = enfriamiento_s

    def evaluar(self, st: dict | None, fila: dict) -> tuple[dict, dict | None]:
        st = dict(st) if st else estado_inicial()
        equipo_id, sensor, valor = fila["equipo_id"], fila["sensor"], fila["valor"]
        minimo, maximo = self.limites.get((equipo_id, sensor), (-math.inf, math.inf))

        if valor < minimo:  # equipo detenido
            return st, None

        sd = math.sqrt(st["var"])
        z = (valor - st["media"]) / sd if st["n"] >= self.calentamiento and sd > 0 else None

        regla = severidad = None
        if valor > maximo:
            regla = "umbral"
            severidad = "alta" if valor > maximo * 1.15 else "media"
        elif z is not None and z > self.umbral_z:
            regla, severidad = "zscore", "media" if z < 2 * self.umbral_z else "alta"

        # La lectura anómala entra recortada a ±umbral_z σ (estimador robusto).
        x = valor
        if z is not None and abs(z) > self.umbral_z:
            x = st["media"] + math.copysign(self.umbral_z * sd, z)
        self._actualizar(st, x)

        if not regla:
            return st, None
        ts = datetime.fromisoformat(fila["ts_evento"]).timestamp()
        ultima = st["ultima_alerta"]
        if ultima is not None and abs(ts - ultima) < self.enfriamiento_s:
            return st, None
        st["ultima_alerta"] = ts
        alerta = {
            "alerta_id": hashlib.sha1(
                f"{fila['event_id']}|{regla}".encode(), usedforsecurity=False
            ).hexdigest()[:20],
            "ts": fila["ts_evento"],
            "ts_deteccion": a_iso(datetime.now(UTC)),
            "equipo_id": equipo_id,
            "sensor": sensor,
            "valor": valor,
            "regla": regla,
            "severidad": severidad,
            "zscore": round(z, 3) if z is not None else None,
            "limite": maximo if regla == "umbral" else None,
            "event_id": fila["event_id"],
        }
        return st, alerta

    def _actualizar(self, st: dict, x: float) -> None:
        st["n"] += 1
        if st["n"] == 1:
            st["media"], st["var"] = x, 0.0
            return
        # Al principio el peso es 1/n (media simple) para que el calentamiento converja rápido.
        a = max(self.alfa, 1.0 / st["n"])
        delta = x - st["media"]
        st["media"] += a * delta
        st["var"] = (1 - a) * (st["var"] + a * delta * delta)
