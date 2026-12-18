"""Simulador de sensores de la faena.

Ejemplos:
    # Tiempo real hacia Kafka (Redpanda expuesto en localhost:19092)
    python -m simulator.main --salida kafka --kafka localhost:19092 --topico sensores

    # Dos horas simuladas, sin esperar, a un archivo JSONL (para probar el pipeline)
    python -m simulator.main --salida archivo --archivo data/eventos.jsonl --modo rapido
        --inicio 2026-11-03T12:00:00+00:00 --duracion-min 120 --semilla 7

Todos los parámetros aceptan también una variable de entorno SIM_<NOMBRE> (por ejemplo,
SIM_PROB_DUPLICADO=0.05), que es como los configura docker-compose.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from comun.catalogo import RUTA_CATALOGO, cargar_catalogo
from simulator.generador import ConfigSimulador, Simulador
from simulator.publicadores import (
    Publicador,
    PublicadorArchivo,
    PublicadorKafka,
    PublicadorStdout,
)

log = logging.getLogger("simulador")


def _env(nombre: str, defecto, tipo=str):
    valor = os.environ.get(f"SIM_{nombre.upper()}")
    return defecto if valor in (None, "") else tipo(valor)


def _argumentos(argv=None) -> argparse.Namespace:
    c = ConfigSimulador()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--salida", choices=["stdout", "archivo", "kafka"], default=_env("salida", "stdout")
    )
    p.add_argument("--archivo", default=_env("archivo", "data/eventos.jsonl"))
    p.add_argument(
        "--kafka", default=_env("kafka", os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"))
    )
    p.add_argument("--topico", default=_env("topico", "sensores"))
    p.add_argument("--catalogo", default=_env("catalogo", str(RUTA_CATALOGO)))
    p.add_argument("--modo", choices=["real", "rapido"], default=_env("modo", "real"))
    p.add_argument("--inicio", default=_env("inicio", None), help="ISO 8601; solo modo rápido")
    p.add_argument(
        "--duracion-min",
        type=float,
        default=_env("duracion_min", 0.0, float),
        help="0 = sin límite (solo en tiempo real)",
    )
    numericos = {
        "intervalo_s": c.intervalo_s,
        "tasa_fallas": c.tasa_fallas,
        "tasa_detenciones": c.tasa_detenciones,
        "prob_tardio": c.prob_tardio,
        "prob_muy_tardio": c.prob_muy_tardio,
        "prob_duplicado": c.prob_duplicado,
        "prob_invalido": c.prob_invalido,
    }
    for nombre, defecto in numericos.items():
        p.add_argument(
            "--" + nombre.replace("_", "-"), type=float, default=_env(nombre, defecto, float)
        )
    p.add_argument("--semilla", type=int, default=_env("semilla", None, int))
    p.add_argument(
        "--episodios",
        default=_env("episodios", None),
        help="JSONL donde guardar los episodios inyectados (verdad de terreno)",
    )
    return p.parse_args(argv)


def _publicador(args) -> Publicador:
    if args.salida == "archivo":
        return PublicadorArchivo(args.archivo)
    if args.salida == "kafka":
        return PublicadorKafka(args.kafka, args.topico)
    return PublicadorStdout()


def main(argv=None) -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    args = _argumentos(argv)
    config = ConfigSimulador(
        intervalo_s=args.intervalo_s,
        tasa_fallas=args.tasa_fallas,
        tasa_detenciones=args.tasa_detenciones,
        prob_tardio=args.prob_tardio,
        prob_muy_tardio=args.prob_muy_tardio,
        prob_duplicado=args.prob_duplicado,
        prob_invalido=args.prob_invalido,
        semilla=args.semilla,
    )
    catalogo = cargar_catalogo(args.catalogo)
    publicador = _publicador(args)

    if args.modo == "rapido":
        if not args.duracion_min:
            raise SystemExit("--duracion-min es obligatorio en modo rápido")
        inicio = datetime.fromisoformat(args.inicio) if args.inicio else datetime.now(UTC)
        sim = Simulador(catalogo, config, inicio)
        fin = inicio + timedelta(minutes=args.duracion_min)
        t = inicio
        while t < fin:
            t = min(t + timedelta(minutes=1), fin)
            publicador.publicar(sim.avanzar(t))
        publicador.publicar(sim.vaciar())
    else:
        ahora = datetime.now(UTC)
        sim = Simulador(catalogo, config, ahora)
        fin = ahora + timedelta(minutes=args.duracion_min) if args.duracion_min else None
        log.info(
            "Simulando %d equipos cada %.1f s hacia %s",
            len(catalogo.equipos),
            config.intervalo_s,
            args.salida,
        )
        ultimo_log = time.monotonic()
        try:
            while fin is None or datetime.now(UTC) < fin:
                publicador.publicar(sim.avanzar(datetime.now(UTC)))
                if time.monotonic() - ultimo_log > 30:
                    log.info("Estadísticas: %s", sim.estadisticas)
                    ultimo_log = time.monotonic()
                time.sleep(0.2)
        except KeyboardInterrupt:
            log.info("Detenido por el usuario")

    publicador.cerrar()
    if args.episodios:
        guardar_episodios(sim, args.episodios)
    log.info("Fin. Estadísticas: %s", json.dumps(sim.estadisticas))


def guardar_episodios(sim: Simulador, ruta: str) -> None:
    Path(ruta).parent.mkdir(parents=True, exist_ok=True)
    with open(ruta, "w", encoding="utf-8") as f:
        for ep in sim.historial_episodios:
            fila = {
                "anomalia_id": ep.anomalia_id,
                "tipo": ep.tipo,
                "equipo_id": ep.equipo_id,
                "sensor": ep.sensor,
                "inicio": ep.inicio.isoformat(),
                "fin": ep.fin.isoformat(),
            }
            f.write(json.dumps(fila) + "\n")


if __name__ == "__main__":
    main()
