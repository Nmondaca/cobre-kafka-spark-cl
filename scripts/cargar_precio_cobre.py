"""Carga el precio diario del cobre (USD/lb, BML) en TimescaleDB desde mindicador.cl.

mindicador.cl no pide registro y publica la misma serie que el BDE del Banco Central. En P1 se
consolida con el BDE y la CMF; aquí basta una fuente, porque el foco es el streaming.

    python -m scripts.cargar_precio_cobre --anios 2025 2026
    (en Docker se ejecuta una vez al levantar el stack: servicio precio-cobre)

Es idempotente (UPSERT por fecha). Fuente: mindicador.cl, con datos del Banco Central de Chile.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import urllib.request
from datetime import UTC, date, datetime

import psycopg

log = logging.getLogger("precio_cobre")
URL = "https://mindicador.cl/api/libra_cobre/{anio}"
SQL = """
insert into precio_cobre (fecha, precio_usd_lb, fuente) values (%s, %s, 'mindicador.cl')
on conflict (fecha) do update set precio_usd_lb = excluded.precio_usd_lb, cargado_en = now()
"""


def descargar(anio: int) -> list[tuple[date, float]]:
    req = urllib.request.Request(URL.format(anio=anio), headers={"User-Agent": "mineria-p2.2"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        datos = json.load(resp)
    serie = []
    for punto in datos.get("serie", []):
        # mindicador entrega la fecha como medianoche de Chile expresada en UTC (p. ej. 03:00Z)
        fecha = datetime.fromisoformat(punto["fecha"].replace("Z", "+00:00"))
        serie.append((fecha.astimezone(UTC).date(), float(punto["valor"])))
    return serie


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    hoy = date.today().year
    p.add_argument("--anios", type=int, nargs="+", default=[hoy - 1, hoy])
    p.add_argument(
        "--dsn",
        default=os.environ.get(
            "TIMESCALE_DSN", "postgresql://mineria:mineria@localhost:5432/mineria"
        ),
    )
    args = p.parse_args()

    filas = []
    for anio in args.anios:
        serie = descargar(anio)
        log.info("%d: %d precios", anio, len(serie))
        filas.extend(serie)
    with psycopg.connect(args.dsn) as conexion, conexion.cursor() as cursor:
        cursor.executemany(SQL, filas)
    log.info("Cargados %d precios del cobre", len(filas))


if __name__ == "__main__":
    main()
