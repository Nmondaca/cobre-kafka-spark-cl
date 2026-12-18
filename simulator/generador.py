"""Generador de lecturas y simulación de la entrega (latencia, atrasos, duplicados e inválidos).

El simulador lleva un reloj propio: `avanzar(hasta)` genera todas las lecturas con
`ts_evento <= hasta` y devuelve los mensajes cuya hora de envío ya llegó. En tiempo real se le
pasa la hora actual; en modo rápido se le pasan instantes simulados sin esperar.
"""

from __future__ import annotations

import heapq
import itertools
import json
import math
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np

from comun.catalogo import Catalogo
from comun.evento import Evento, a_iso
from simulator.anomalias import Episodio, GeneradorEpisodios

TAU_DERIVA_S = 600.0  # constante de tiempo del vagabundeo lento (Ornstein-Uhlenbeck)
CORRUPCIONES = ("json_truncado", "valor_texto", "sin_equipo", "sensor_desconocido")


@dataclass
class ConfigSimulador:
    intervalo_s: float = 5.0  # cada cuánto reporta cada sensor
    tasa_fallas: float = 0.5  # episodios de falla por equipo y hora
    tasa_detenciones: float = 0.1  # detenciones por equipo y hora
    prob_tardio: float = 0.02  # llega entre 30 s y 4 min tarde (dentro de la tolerancia)
    prob_muy_tardio: float = 0.005  # llega entre 6 y 15 min tarde (fuera de la tolerancia)
    prob_duplicado: float = 0.01  # se reenvía con el mismo event_id
    prob_invalido: float = 0.002  # el payload llega corrupto
    semilla: int | None = None


@dataclass(order=True)
class Mensaje:
    ts_envio: datetime
    orden: int
    data: bytes = field(compare=False)
    atributos: dict[str, str] = field(compare=False)


class Simulador:
    def __init__(self, catalogo: Catalogo, config: ConfigSimulador, inicio: datetime):
        self.catalogo = catalogo
        self.config = config
        self.rng = np.random.default_rng(config.semilla)
        self.episodios_gen = GeneradorEpisodios(
            self.rng, config.tasa_fallas, config.tasa_detenciones
        )
        self.reloj = inicio
        self.episodios: list[Episodio] = []
        self.historial_episodios: list[Episodio] = []
        self._deriva = {(e.equipo_id, s): 0.0 for e in catalogo.equipos for s in e.sensores}
        self._cola: list[Mensaje] = []
        self._contador = itertools.count()
        self.estadisticas = {
            "lecturas": 0,
            "mensajes": 0,
            "tardios": 0,
            "muy_tardios": 0,
            "duplicados": 0,
            "invalidos": 0,
        }

    # --- generación -----------------------------------------------------------------------
    def avanzar(self, hasta: datetime) -> list[Mensaje]:
        dt = timedelta(seconds=self.config.intervalo_s)
        while self.reloj + dt <= hasta:
            self.reloj += dt
            self._tick(self.reloj)
        return self._entregar(hasta)

    def vaciar(self) -> list[Mensaje]:
        """Entrega todo lo que queda en cola (para terminar el modo rápido)."""
        return self._entregar(datetime.max.replace(tzinfo=self.reloj.tzinfo))

    def _tick(self, ts: datetime) -> None:
        cfg = self.config
        for equipo in self.catalogo.equipos:
            nuevos = self.episodios_gen.sortear(equipo, ts, cfg.intervalo_s)
            self.episodios.extend(nuevos)
            self.historial_episodios.extend(nuevos)
            for sensor, rango in equipo.sensores.items():
                # Cada sensor mide en un instante aleatorio dentro del intervalo.
                ts_evento = ts + timedelta(seconds=float(self.rng.uniform(0, cfg.intervalo_s)))
                valor = self._normal(equipo.equipo_id, sensor, rango.media, rango.desviacion)
                episodio = next(
                    (
                        ep
                        for ep in self.episodios
                        if ep.equipo_id == equipo.equipo_id and ep.afecta(sensor, ts_evento)
                    ),
                    None,
                )
                if episodio:
                    valor = episodio.aplicar(valor, rango, ts_evento, self.rng)
                evento = Evento(
                    event_id=str(uuid.UUID(bytes=self.rng.bytes(16), version=4)),
                    equipo_id=equipo.equipo_id,
                    tipo_equipo=equipo.tipo_equipo,
                    sensor=sensor,
                    valor=round(max(valor, 0.0), 3),
                    unidad=rango.unidad,
                    ts_evento=ts_evento,
                    ts_envio=ts_evento,
                )
                self.estadisticas["lecturas"] += 1
                self._programar(evento, episodio)
        self.episodios = [ep for ep in self.episodios if ep.fin >= ts]

    def _normal(self, equipo_id: str, sensor: str, media: float, desviacion: float) -> float:
        """Media + vagabundeo lento (OU, desviación estacionaria 0,5 σ) + ruido blanco (σ)."""
        dt = self.config.intervalo_s
        a = math.exp(-dt / TAU_DERIVA_S)
        x = self._deriva[(equipo_id, sensor)]
        x = a * x + 0.5 * desviacion * math.sqrt(1 - a * a) * self.rng.standard_normal()
        self._deriva[(equipo_id, sensor)] = x
        return media + x + desviacion * self.rng.standard_normal()

    # --- entrega --------------------------------------------------------------------------
    def _programar(self, evento: Evento, episodio: Episodio | None) -> None:
        cfg, rng = self.config, self.rng
        atributos = {"ts_evento": a_iso(evento.ts_evento), "equipo_id": evento.equipo_id}
        if episodio:
            atributos["anomalia_inyectada"] = episodio.tipo
            atributos["anomalia_id"] = episodio.anomalia_id

        u = rng.random()
        if u < cfg.prob_muy_tardio:
            retraso, entrega = rng.uniform(360, 900), "muy_tardio"
        elif u < cfg.prob_muy_tardio + cfg.prob_tardio:
            retraso, entrega = rng.uniform(30, 240), "tardio"
        else:
            retraso, entrega = rng.lognormal(math.log(0.3), 0.6), "normal"
        if entrega != "normal":
            self.estadisticas[entrega + "s"] += 1

        corrupcion = None
        if rng.random() < cfg.prob_invalido:
            corrupcion = str(rng.choice(CORRUPCIONES))
            self.estadisticas["invalidos"] += 1

        envio = evento.ts_evento + timedelta(seconds=float(retraso))
        self._encolar(evento, envio, {**atributos, "entrega": entrega}, corrupcion)
        if rng.random() < cfg.prob_duplicado:
            self.estadisticas["duplicados"] += 1
            reenvio = envio + timedelta(seconds=float(rng.uniform(0.2, 5)))
            self._encolar(evento, reenvio, {**atributos, "entrega": "duplicado"}, corrupcion)

    def _encolar(self, evento, envio, atributos, corrupcion) -> None:
        data = serializar(evento.model_copy(update={"ts_envio": envio}), corrupcion)
        if corrupcion:
            atributos = {**atributos, "invalido_inyectado": corrupcion}
        heapq.heappush(self._cola, Mensaje(envio, next(self._contador), data, atributos))

    def _entregar(self, hasta: datetime) -> list[Mensaje]:
        listos = []
        while self._cola and self._cola[0].ts_envio <= hasta:
            listos.append(heapq.heappop(self._cola))
        self.estadisticas["mensajes"] += len(listos)
        return listos


def serializar(evento: Evento, corrupcion: str | None) -> bytes:
    cuerpo = evento.model_dump(mode="json")
    cuerpo["ts_evento"] = a_iso(evento.ts_evento)
    cuerpo["ts_envio"] = a_iso(evento.ts_envio)
    if corrupcion == "valor_texto":
        cuerpo["valor"] = "ERR#"
    elif corrupcion == "sin_equipo":
        del cuerpo["equipo_id"]
    elif corrupcion == "sensor_desconocido":
        cuerpo["sensor"] = "presion_xx"
    texto = json.dumps(cuerpo, ensure_ascii=False)
    if corrupcion == "json_truncado":
        texto = texto[: len(texto) // 2]
    return texto.encode("utf-8")
