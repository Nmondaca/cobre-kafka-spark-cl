"""Notificador: consume el tópico de alertas y las reenvía a Slack (o al log si no hay webhook).

    python -m notifier.main --kafka localhost:19092 --topico alertas

Grupo de consumidores "notificador": si se reinicia, retoma desde el último offset confirmado.
El offset se confirma después de notificar (at-least-once); la ventana de silencio por equipo y
sensor absorbe las alertas repetidas.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import urllib.request

from confluent_kafka import Consumer, KafkaError

log = logging.getLogger("notificador")

ORDEN_SEVERIDAD = {"media": 1, "alta": 2}
EMOJI = {"media": ":warning:", "alta": ":rotating_light:"}


def formatear(alerta: dict) -> str:
    detalle = (
        f"límite {alerta['limite']}"
        if alerta["regla"] == "umbral"
        else f"z = {alerta.get('zscore')}"
    )
    return (
        f"{EMOJI.get(alerta['severidad'], '')} *{alerta['equipo_id']}* · {alerta['sensor']} = "
        f"{alerta['valor']} ({alerta['regla']}, {detalle}) · severidad {alerta['severidad']} · "
        f"{alerta['ts']}"
    )


class Notificador:
    def __init__(self, webhook: str | None, severidad_minima: str, silencio_s: float):
        self.webhook = webhook
        self.minimo = ORDEN_SEVERIDAD[severidad_minima]
        self.silencio_s = silencio_s
        self._ultimo: dict[tuple[str, str], float] = {}

    def debe_notificar(self, alerta: dict, ahora: float) -> bool:
        if ORDEN_SEVERIDAD.get(alerta.get("severidad"), 0) < self.minimo:
            return False
        clave = (alerta["equipo_id"], alerta["sensor"])
        if ahora - self._ultimo.get(clave, float("-inf")) < self.silencio_s:
            return False
        self._ultimo[clave] = ahora
        return True

    def enviar(self, texto: str) -> None:
        if not self.webhook:
            log.info("ALERTA %s", texto)
            return
        cuerpo = json.dumps({"text": texto}).encode("utf-8")
        req = urllib.request.Request(
            self.webhook, data=cuerpo, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--kafka", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"))
    p.add_argument("--topico", default=os.environ.get("TOPICO_ALERTAS", "alertas"))
    p.add_argument(
        "--severidad-minima",
        choices=list(ORDEN_SEVERIDAD),
        default=os.environ.get("NOTIF_SEVERIDAD_MINIMA", "media"),
    )
    p.add_argument(
        "--silencio-s", type=float, default=float(os.environ.get("NOTIF_SILENCIO_S", "300"))
    )
    args = p.parse_args()

    notificador = Notificador(
        os.environ.get("SLACK_WEBHOOK_URL") or None, args.severidad_minima, args.silencio_s
    )
    consumidor = Consumer(
        {
            "bootstrap.servers": args.kafka,
            "group.id": "notificador",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumidor.subscribe([args.topico])
    destino = "a Slack" if notificador.webhook else "al log"
    log.info("Escuchando %s; las alertas van %s", args.topico, destino)
    try:
        while True:
            msg = consumidor.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Error de Kafka: %s", msg.error())
                continue
            try:
                alerta = json.loads(msg.value())
                if notificador.debe_notificar(alerta, time.monotonic()):
                    notificador.enviar(formatear(alerta))
            except Exception:
                log.exception("No se pudo procesar la alerta en el offset %s", msg.offset())
            consumidor.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumidor.close()


if __name__ == "__main__":
    main()
