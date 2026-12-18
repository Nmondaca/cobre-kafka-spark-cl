"""Mide la detección de anomalías contra los episodios que inyectó el simulador.

Genera `--horas` simuladas en memoria, entrega los mensajes en orden de llegada (como los vería
el job de Spark), descarta inválidos y duplicados, y pasa cada lectura por el mismo `Detector`
que usa applyInPandasWithState. Luego cruza alertas con episodios:

- Un episodio de falla (pico, escalón, deriva) se considera detectado si hay una alerta del mismo
  equipo y sensor con ts entre su inicio y su fin + `--margen-s`.
- Una alerta que no cae en ningún episodio de falla es un falso positivo.
- Las detenciones no son fallas de sensor: no cuentan como episodios a detectar y no generan
  alertas por diseño (las lecturas bajo el mínimo normal se ignoran).

Uso:
    python -m scripts.evaluar_deteccion --horas 24 --semilla 42 [--umbral-z 5] [--json salida.json]
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import defaultdict
from datetime import UTC, datetime, timedelta

from pydantic import ValidationError

from comun.catalogo import cargar_catalogo
from comun.detector import Detector, limites_desde_catalogo
from comun.evento import Evento, a_iso
from simulator.generador import ConfigSimulador, Simulador


def evaluar(horas: float, semilla: int, umbral_z: float, margen_s: float) -> dict:
    catalogo = cargar_catalogo()
    inicio = datetime(2026, 11, 3, 0, 0, tzinfo=UTC)
    sim = Simulador(catalogo, ConfigSimulador(semilla=semilla), inicio)
    detector = Detector(limites_desde_catalogo(catalogo), umbral_z=umbral_z)

    vistos: set[str] = set()
    estados: dict[tuple[str, str], dict] = {}
    alertas: list[dict] = []
    n_lecturas = 0

    def procesar(mensajes):
        nonlocal n_lecturas
        for m in mensajes:
            try:
                ev = Evento.model_validate_json(m.data)
            except ValidationError:
                continue
            if ev.event_id in vistos:
                continue
            vistos.add(ev.event_id)
            n_lecturas += 1
            fila = {
                "event_id": ev.event_id,
                "equipo_id": ev.equipo_id,
                "sensor": ev.sensor,
                "valor": ev.valor,
                "ts_evento": a_iso(ev.ts_evento),
            }
            clave = (ev.equipo_id, ev.sensor)
            estados[clave], alerta = detector.evaluar(estados.get(clave), fila)
            if alerta:
                alertas.append(alerta)

    fin = inicio + timedelta(hours=horas)
    t = inicio
    while t < fin:
        t += timedelta(minutes=1)
        procesar(sim.avanzar(t))
    procesar(sim.vaciar())

    fallas = [ep for ep in sim.historial_episodios if ep.tipo != "detencion"]
    margen = timedelta(seconds=margen_s)
    por_tipo = defaultdict(lambda: {"episodios": 0, "detectados": 0, "demoras_s": []})
    alertas_verdaderas: set[str] = set()
    for ep in fallas:
        stats = por_tipo[ep.tipo]
        stats["episodios"] += 1
        coinciden = [
            a
            for a in alertas
            if a["equipo_id"] == ep.equipo_id
            and a["sensor"] == ep.sensor
            and ep.inicio <= datetime.fromisoformat(a["ts"]) <= ep.fin + margen
        ]
        if coinciden:
            stats["detectados"] += 1
            primera = min(datetime.fromisoformat(a["ts"]) for a in coinciden)
            stats["demoras_s"].append((primera - ep.inicio).total_seconds())
            alertas_verdaderas.update(a["alerta_id"] for a in coinciden)

    resumen_tipos = {
        tipo: {
            "episodios": s["episodios"],
            "detectados": s["detectados"],
            "tasa_deteccion": round(s["detectados"] / s["episodios"], 3),
            "demora_mediana_s": round(statistics.median(s["demoras_s"]), 1)
            if s["demoras_s"]
            else None,
        }
        for tipo, s in sorted(por_tipo.items())
    }
    n_ep = sum(s["episodios"] for s in por_tipo.values())
    n_det = sum(s["detectados"] for s in por_tipo.values())
    falsos = [a for a in alertas if a["alerta_id"] not in alertas_verdaderas]
    return {
        "horas": horas,
        "semilla": semilla,
        "umbral_z": umbral_z,
        "lecturas_unicas": n_lecturas,
        "detenciones": sum(1 for ep in sim.historial_episodios if ep.tipo == "detencion"),
        "episodios_falla": n_ep,
        "detectados": n_det,
        "tasa_deteccion": round(n_det / n_ep, 3) if n_ep else None,
        "alertas": len(alertas),
        "falsos_positivos": len(falsos),
        "precision_alertas": round(1 - len(falsos) / len(alertas), 3) if alertas else None,
        "falsos_positivos_por_hora": round(len(falsos) / horas, 2),
        "por_tipo": resumen_tipos,
        "falsos_por_regla": dict(
            sorted(
                {r: sum(1 for a in falsos if a["regla"] == r) for r in ("umbral", "zscore")}.items()
            )
        ),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--horas", type=float, default=24)
    p.add_argument("--semilla", type=int, default=42)
    p.add_argument("--umbral-z", type=float, default=5.0)
    p.add_argument("--margen-s", type=float, default=60)
    p.add_argument("--json", help="Guardar el resultado en este archivo")
    args = p.parse_args()
    resultado = evaluar(args.horas, args.semilla, args.umbral_z, args.margen_s)
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    print(texto)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            f.write(texto + "\n")


if __name__ == "__main__":
    main()
