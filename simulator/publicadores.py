"""Destinos de los mensajes del simulador: salida estándar, archivo JSONL o Kafka (Redpanda)."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Protocol

from confluent_kafka import Producer

from simulator.generador import Mensaje

log = logging.getLogger(__name__)


class Publicador(Protocol):
    def publicar(self, mensajes: list[Mensaje]) -> None: ...
    def cerrar(self) -> None: ...


def sobre_jsonl(m: Mensaje) -> str:
    """Una línea JSONL con el payload y los atributos (los headers en Kafka)."""
    return json.dumps(
        {"data": m.data.decode("utf-8", errors="replace"), "attributes": m.atributos},
        ensure_ascii=False,
    )


class PublicadorStdout:
    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            sys.stdout.write(sobre_jsonl(m) + "\n")
        sys.stdout.flush()

    def cerrar(self) -> None:
        pass


class PublicadorArchivo:
    def __init__(self, ruta: str | Path):
        Path(ruta).parent.mkdir(parents=True, exist_ok=True)
        self._f = open(ruta, "w", encoding="utf-8")  # noqa: SIM115

    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            self._f.write(sobre_jsonl(m) + "\n")

    def cerrar(self) -> None:
        self._f.close()


class PublicadorKafka:
    """Publica en un tópico de Kafka.

    - key = equipo_id: todas las lecturas de un equipo caen en la misma partición y conservan
      su orden de envío.
    - headers = los atributos del simulador (ts_evento, entrega, anomalía inyectada...), el
      equivalente a los atributos de Pub/Sub en P2.
    - timestamp del mensaje = ts_envio (CreateTime). Spark lo lee como hora de llegada para
      contar eventos tardíos; la ventana se agrupa por ts_evento del payload.
    - acks=all + idempotencia: el productor no duplica por reintentos de red. Los duplicados
      que inyecta el simulador son mensajes distintos con el mismo event_id, a propósito.
    """

    def __init__(self, servidores: str, topico: str):
        self._topico = topico
        self._productor = Producer(
            {
                "bootstrap.servers": servidores,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 50,
                "compression.type": "zstd",
            }
        )
        self._errores = 0

    def _reporte(self, err, _msg) -> None:
        if err is not None:
            self._errores += 1
            log.error("No se pudo publicar: %s", err)

    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            self._productor.produce(
                self._topico,
                key=m.atributos.get("equipo_id", "").encode(),
                value=m.data,
                headers=list(m.atributos.items()),
                timestamp=int(m.ts_envio.timestamp() * 1000),
                on_delivery=self._reporte,
            )
            self._productor.poll(0)

    def cerrar(self) -> None:
        pendientes = self._productor.flush(30)
        if pendientes or self._errores:
            log.warning("Sin confirmar: %d · con error: %d", pendientes, self._errores)
