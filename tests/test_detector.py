"""Reglas de detección (umbral y z-score) sobre secuencias controladas, sin Spark."""

from __future__ import annotations

import numpy as np

from comun.detector import Detector
from tests.utilidades import evento

LIMITES = {("MOLINO-01", "vibracion"): (0.5, 7.1)}


def _correr(valores, paso_s=5.0):
    detector = Detector(LIMITES, umbral_z=5.0)
    st, alertas = None, []
    for i, v in enumerate(valores):
        st, alerta = detector.evaluar(st, evento(f"evento-{i:05d}", i * paso_s, valor=float(v)))
        if alerta:
            alertas.append((i, alerta))
    return st, alertas


def _normales(n, semilla=1):
    return list(np.random.default_rng(semilla).normal(3.2, 0.3, n))


def test_ruido_normal_no_genera_alertas():
    _, alertas = _correr(_normales(2000))
    assert alertas == []


def test_pico_genera_alerta_zscore():
    valores = _normales(100)
    valores[60] = 3.2 + 12 * 0.3  # 6,8: bajo el máximo normal, pero muy lejos de la media
    _, alertas = _correr(valores)
    assert [(i, a["regla"]) for i, a in alertas] == [(60, "zscore")]


def test_valor_sobre_el_maximo_genera_alerta_de_umbral_alta():
    valores = _normales(10)  # aún en calentamiento: el z-score no opera
    valores[5] = 9.0  # supera el máximo normal (7,1) en más de 15 %
    _, alertas = _correr(valores)
    assert [(i, a["regla"], a["severidad"]) for i, a in alertas] == [(5, "umbral", "alta")]


def test_enfriamiento_evita_repetir_la_alerta():
    valores = _normales(100)
    for i in range(60, 80):  # escalón de 100 s sobre el máximo
        valores[i] = 8.0
    _, alertas = _correr(valores)
    # Una alerta al inicio y otra al cumplirse 60 s (12 lecturas de 5 s).
    assert [i for i, _ in alertas] == [60, 72]


def test_detencion_no_alerta_ni_contamina_la_media():
    valores = _normales(100)
    st_antes, _ = _correr(valores)
    st, alertas = _correr([*valores, *[0.1] * 50, *_normales(20, semilla=2)])
    assert alertas == []
    assert abs(st["media"] - st_antes["media"]) < 0.3


def test_zscore_muy_alto_es_severidad_alta():
    valores = _normales(100)
    valores[60] = 7.0  # z ≈ 12 > 2 × umbral_z, todavía bajo el máximo normal (7,1)
    _, alertas = _correr(valores)
    assert [(i, a["regla"], a["severidad"]) for i, a in alertas] == [(60, "zscore", "alta")]


def test_umbral_apenas_superado_es_severidad_media_y_trae_limite():
    valores = _normales(10)
    valores[5] = 7.5  # sobre 7,1 pero menos de 15 % por encima
    _, [(_, alerta)] = _correr(valores)
    assert (alerta["regla"], alerta["severidad"], alerta["limite"]) == ("umbral", "media", 7.1)


def test_sensor_sin_limites_en_el_catalogo_solo_usa_zscore():
    detector = Detector({}, umbral_z=5.0)
    st, alertas = None, []
    valores = _normales(100)
    valores[60] = 50.0
    for i, v in enumerate(valores):
        st, alerta = detector.evaluar(st, evento(f"e-{i:06d}", i * 5.0, valor=float(v)))
        if alerta:
            alertas.append(alerta)
    assert [a["regla"] for a in alertas] == ["zscore"]


def test_pico_aislado_no_infla_la_varianza():
    """La lectura anómala entra recortada a umbral_z σ: no ensancha la banda para la siguiente."""
    valores = _normales(100)
    st_sin, _ = _correr(valores[:61])
    valores[60] = 1000.0
    st_con, _ = _correr(valores[:61])
    assert st_con["var"] < 3 * st_sin["var"]
    assert abs(st_con["media"] - st_sin["media"]) < 0.2


def test_enfriamiento_tolera_eventos_desordenados():
    """Una alerta con ts anterior a la última, dentro de 60 s, también se silencia."""
    detector = Detector(LIMITES)
    st, a1 = detector.evaluar(None, evento("evento-00100", 100.0, valor=9.0))
    st, a2 = detector.evaluar(st, evento("evento-00090", 90.0, valor=9.0))
    assert a1 is not None and a2 is None


def test_alerta_id_es_determinista():
    valores = _normales(10)
    valores[5] = 9.0
    _, a1 = _correr(valores)
    _, a2 = _correr(valores)
    assert a1[0][1]["alerta_id"] == a2[0][1]["alerta_id"]
