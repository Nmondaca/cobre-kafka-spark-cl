"""Catálogo de equipos de la faena.

Lo usan el simulador (para generar lecturas) y el pipeline (para las reglas de umbral).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

RUTA_CATALOGO = Path(__file__).resolve().parent.parent / "simulator" / "equipos.yaml"


@dataclass(frozen=True)
class RangoSensor:
    media: float
    desviacion: float
    min_normal: float
    max_normal: float
    unidad: str


@dataclass(frozen=True)
class Equipo:
    equipo_id: str
    tipo_equipo: str
    area: str
    capacidad_tph: float
    sensores: dict[str, RangoSensor]


@dataclass(frozen=True)
class Catalogo:
    faena: str
    ley_media_cu_pct: float
    recuperacion_pct: float
    equipos: tuple[Equipo, ...]
    equipo_produccion: str

    def equipo(self, equipo_id: str) -> Equipo:
        for e in self.equipos:
            if e.equipo_id == equipo_id:
                return e
        raise KeyError(equipo_id)

    def rango(self, equipo_id: str, sensor: str) -> RangoSensor | None:
        try:
            return self.equipo(equipo_id).sensores.get(sensor)
        except KeyError:
            return None


def cargar_catalogo(ruta: Path | str = RUTA_CATALOGO) -> Catalogo:
    crudo = yaml.safe_load(Path(ruta).read_text(encoding="utf-8"))
    tipos = crudo["tipos"]
    equipos = []
    for e in crudo["equipos"]:
        medias = e.get("medias", {})
        sensores = {
            nombre: RangoSensor(**{**rango, "media": medias.get(nombre, rango["media"])})
            for nombre, rango in tipos[e["tipo_equipo"]].items()
        }
        equipos.append(
            Equipo(
                equipo_id=e["equipo_id"],
                tipo_equipo=e["tipo_equipo"],
                area=e["area"],
                capacidad_tph=float(e["capacidad_tph"]),
                sensores=sensores,
            )
        )
    return Catalogo(
        faena=crudo["faena"],
        ley_media_cu_pct=float(crudo["ley_media_cu_pct"]),
        recuperacion_pct=float(crudo["recuperacion_pct"]),
        equipos=tuple(equipos),
        equipo_produccion=crudo["equipo_produccion"],
    )
