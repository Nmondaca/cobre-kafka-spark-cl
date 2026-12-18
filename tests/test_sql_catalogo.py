"""El catálogo cargado en TimescaleDB (02_catalogo.sql) está sincronizado con equipos.yaml."""

from __future__ import annotations

from scripts.generar_sql_catalogo import DESTINO, generar


def test_sql_del_catalogo_esta_al_dia():
    assert DESTINO.read_text(encoding="utf-8") == generar(), (
        "Correr: python -m scripts.generar_sql_catalogo"
    )
