"""Episodios anómalos que el simulador inyecta sobre la señal normal.

Cada episodio afecta a un equipo (y, salvo la detención, a un solo sensor) durante un intervalo
de tiempo simulado. El simulador etiqueta cada lectura afectada con el tipo y el id del episodio;
esa etiqueta viaja como atributo del mensaje y solo se usa para medir la detección, nunca para
detectar.

Tipos:
- pico: una lectura aislada muy por sobre lo normal (golpe, falla de medición).
- escalon: la señal sube varias desviaciones y se queda ahí entre 30 s y 2 min (sobrecarga).
- deriva: la señal sube de forma gradual hasta pasar el máximo normal (desgaste de rodamiento).
- detencion: el equipo se detiene entre 5 y 20 min; todas sus lecturas caen bajo el mínimo
  normal. No es una falla del sensor sino una pérdida de disponibilidad.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np

from comun.catalogo import Equipo, RangoSensor

TIPOS_FALLA = ("pico", "escalon", "deriva")
SENSORES_DERIVA = ("temperatura", "vibracion")


@dataclass
class Episodio:
    anomalia_id: str
    tipo: str
    equipo_id: str
    sensor: str | None  # None: afecta a todos los sensores del equipo (detención)
    inicio: datetime
    fin: datetime
    magnitud: float = 0.0  # en desviaciones estándar (pico y escalón)
    meta: dict = field(default_factory=dict)

    def activo(self, ts: datetime) -> bool:
        return self.inicio <= ts <= self.fin

    def afecta(self, sensor: str, ts: datetime) -> bool:
        if self.tipo == "pico" and self.meta.get("usado"):
            return False
        return self.activo(ts) and (self.sensor is None or self.sensor == sensor)

    def aplicar(self, normal: float, rango: RangoSensor, ts: datetime, rng: np.random.Generator):
        """Devuelve la lectura alterada por el episodio."""
        if self.tipo == "detencion":
            return rango.min_normal * rng.uniform(0.02, 0.6)
        if self.tipo == "pico":
            self.meta["usado"] = True
        if self.tipo in ("pico", "escalon"):
            return normal + self.magnitud * rango.desviacion
        if self.tipo == "deriva":
            avance = (ts - self.inicio) / (self.fin - self.inicio)
            objetivo = rango.max_normal * 1.15
            return normal + avance * (objetivo - rango.media)
        raise ValueError(self.tipo)


class GeneradorEpisodios:
    """Sortea episodios nuevos como procesos de Poisson por equipo.

    `tasa_fallas` y `tasa_detenciones` son episodios por equipo y por hora.
    """

    def __init__(self, rng: np.random.Generator, tasa_fallas: float, tasa_detenciones: float):
        self.rng = rng
        self.tasa_fallas = tasa_fallas
        self.tasa_detenciones = tasa_detenciones

    def sortear(self, equipo: Equipo, ts: datetime, dt_s: float) -> list[Episodio]:
        nuevos = []
        horas = dt_s / 3600
        if self.rng.random() < self.tasa_fallas * horas:
            nuevos.append(self._falla(equipo, ts, dt_s))
        if self.rng.random() < self.tasa_detenciones * horas:
            dur = timedelta(minutes=float(self.rng.uniform(5, 20)))
            nuevos.append(self._episodio("detencion", equipo.equipo_id, None, ts, dur))
        return nuevos

    def _falla(self, equipo: Equipo, ts: datetime, dt_s: float) -> Episodio:
        tipo = str(self.rng.choice(TIPOS_FALLA))
        sensores = list(equipo.sensores)
        if tipo == "deriva":
            candidatos = [s for s in sensores if s in SENSORES_DERIVA] or sensores
            sensor = str(self.rng.choice(candidatos))
            dur = timedelta(minutes=float(self.rng.uniform(3, 6)))
            return self._episodio(tipo, equipo.equipo_id, sensor, ts, dur)
        sensor = str(self.rng.choice(sensores))
        if tipo == "pico":
            # Una sola lectura: la primera de ese sensor que caiga en el intervalo siguiente.
            ep = self._episodio(tipo, equipo.equipo_id, sensor, ts, timedelta(seconds=dt_s))
            ep.magnitud = float(self.rng.uniform(8, 15))
            return ep
        dur = timedelta(seconds=float(self.rng.uniform(30, 120)))
        ep = self._episodio(tipo, equipo.equipo_id, sensor, ts, dur)
        ep.magnitud = float(self.rng.uniform(6, 10))
        return ep

    @staticmethod
    def _episodio(tipo, equipo_id, sensor, inicio, dur) -> Episodio:
        return Episodio(
            anomalia_id=uuid.uuid4().hex[:12],
            tipo=tipo,
            equipo_id=equipo_id,
            sensor=sensor,
            inicio=inicio,
            fin=inicio + dur,
        )
