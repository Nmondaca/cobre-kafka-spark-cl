"""Genera sql/init/02_catalogo.sql desde simulator/equipos.yaml (una sola fuente de verdad).

python -m scripts.generar_sql_catalogo
"""

from __future__ import annotations

from pathlib import Path

from comun.catalogo import cargar_catalogo

DESTINO = Path(__file__).resolve().parent.parent / "sql" / "init" / "02_catalogo.sql"


def _lit(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int | float):
        return repr(float(v))
    return "'" + str(v).replace("'", "''") + "'"


def _insert(tabla: str, filas: list[dict]) -> str:
    columnas = ", ".join(filas[0])
    valores = ",\n    ".join("(" + ", ".join(_lit(v) for v in f.values()) + ")" for f in filas)
    return f"insert into {tabla} ({columnas}) values\n    {valores};\n"


def generar() -> str:
    c = cargar_catalogo()
    equipos = [
        {
            "equipo_id": e.equipo_id,
            "tipo_equipo": e.tipo_equipo,
            "area": e.area,
            "capacidad_tph": e.capacidad_tph,
            "es_equipo_produccion": e.equipo_id == c.equipo_produccion,
        }
        for e in c.equipos
    ]
    rangos = [
        {
            "equipo_id": e.equipo_id,
            "sensor": s,
            "unidad": r.unidad,
            "media": r.media,
            "min_normal": r.min_normal,
            "max_normal": r.max_normal,
        }
        for e in c.equipos
        for s, r in e.sensores.items()
    ]
    parametros = [
        {
            "faena": c.faena,
            "ley_media_cu_pct": c.ley_media_cu_pct,
            "recuperacion_pct": c.recuperacion_pct,
            "equipo_produccion": c.equipo_produccion,
        }
    ]
    return (
        "-- Generado por scripts/generar_sql_catalogo.py desde simulator/equipos.yaml. "
        "No editar a mano.\n\n"
        + _insert("equipos", equipos)
        + "\n"
        + _insert("rangos_sensor", rangos)
        + "\n"
        + _insert("parametros_faena", parametros)
    )


def main() -> None:
    DESTINO.write_text(generar(), encoding="utf-8")
    print(f"Escrito {DESTINO}")


if __name__ == "__main__":
    main()
