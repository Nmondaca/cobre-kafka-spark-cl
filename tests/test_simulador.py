"""El simulador produce lo que promete: atrasos, duplicados, inválidos y episodios etiquetados."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from comun.catalogo import cargar_catalogo
from comun.evento import Evento
from simulator.generador import ConfigSimulador, Simulador

INICIO = datetime(2026, 11, 3, 12, 0, tzinfo=UTC)


def _simular(minutos=60, **config):
    sim = Simulador(cargar_catalogo(), ConfigSimulador(semilla=3, **config), INICIO)
    mensajes = sim.avanzar(INICIO + timedelta(minutes=minutos)) + sim.vaciar()
    return sim, mensajes


def test_catalogo():
    c = cargar_catalogo()
    assert len(c.equipos) == 8
    assert c.rango("CORREA-02", "flujo").media == 2300.0  # sobrescrita por el equipo
    assert c.equipo(c.equipo_produccion).tipo_equipo == "correa"


def test_misma_semilla_mismos_mensajes():
    _, a = _simular(10)
    _, b = _simular(10)
    assert [m.data for m in a] == [m.data for m in b]


def test_volumen_y_orden_de_entrega():
    sim, mensajes = _simular(10)
    lecturas = 26 * (10 * 60 // 5)  # 26 series cada 5 s
    assert sim.estadisticas["lecturas"] == lecturas
    assert len(mensajes) == lecturas + sim.estadisticas["duplicados"]
    envios = [m.ts_envio for m in mensajes]
    assert envios == sorted(envios)


def test_duplicados_comparten_event_id():
    _, mensajes = _simular(30, prob_duplicado=0.2, prob_invalido=0)
    ids = [json.loads(m.data)["event_id"] for m in mensajes]
    duplicados = [m for m in mensajes if m.atributos["entrega"] == "duplicado"]
    assert duplicados
    assert len(set(ids)) == len(ids) - len(duplicados)


def test_atrasos_segun_su_tipo():
    _, mensajes = _simular(30, prob_tardio=0.1, prob_muy_tardio=0.05, prob_invalido=0)
    for m in mensajes:
        ev = json.loads(m.data)
        retraso = (m.ts_envio - datetime.fromisoformat(ev["ts_evento"])).total_seconds()
        entrega = m.atributos["entrega"]
        if entrega == "tardio":
            assert 30 <= retraso <= 240
        elif entrega == "muy_tardio":
            assert 360 <= retraso <= 900
        elif entrega == "normal":
            assert retraso < 30


def test_invalidos_no_validan():
    _, mensajes = _simular(30, prob_invalido=0.05)
    invalidos = [m for m in mensajes if "invalido_inyectado" in m.atributos]
    assert invalidos
    for m in invalidos:
        with pytest.raises(ValidationError):
            Evento.model_validate_json(m.data)


def test_episodios_etiquetan_lecturas():
    sim, mensajes = _simular(120, tasa_fallas=3, tasa_detenciones=1)
    ids = {ep.anomalia_id for ep in sim.historial_episodios}
    etiquetados = {m.atributos["anomalia_id"] for m in mensajes if "anomalia_id" in m.atributos}
    assert etiquetados
    assert etiquetados <= ids
