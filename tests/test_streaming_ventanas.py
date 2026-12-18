"""Ventanas con watermark en Spark Structured Streaming (modo append).

Mismo escenario que P2 con TestStream, pero aquí el watermark se mueve con los datos: después
de cada micro-batch vale (máximo ts_evento visto − tolerancia). Se demuestra que:
- un duplicado se cuenta una sola vez;
- un evento atrasado que llega antes de que el watermark cierre su ventana entra en ella y queda
  marcado como tardío;
- un evento que llega después de cerrada la ventana se descarta;
- cada ventana se escribe una sola vez (resultado final, sin paneles LATE).
"""

from __future__ import annotations

import pytest

from streaming.transformaciones import agregar_por_ventana, parsear, validos
from tests.kafka_simulado import FuenteDeArchivos, evento, mensaje
from tests.utilidades import iso

pytestmark = pytest.mark.spark


def test_duplicado_tardio_y_muy_tardio(spark, tmp_path):
    fuente = FuenteDeArchivos(spark, tmp_path / "entrada")
    agregados = agregar_por_ventana(
        validos(parsear(fuente.stream())), ventana_s=60, tolerancia="5 minutes"
    )
    consulta = (
        agregados.writeStream.format("memory")
        .queryName("agg_test")
        .outputMode("append")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        e1 = evento("evento-0001", 10, valor=1.0)
        # Lote 1 (watermark inicial: ninguno). Ventana [12:00, 12:01) y [12:01, 12:02).
        fuente.enviar(
            [
                mensaje(e1, 10.5, 0),
                mensaje(evento("evento-0002", 20, valor=3.0), 20.5, 1),
                mensaje(e1, 12, 2, entrega="duplicado"),
                mensaje(evento("evento-0005", 70, valor=2.0), 70.5, 3),
                mensaje('{"event_id": "roto', 71, 4),
            ]
        )
        consulta.processAllAvailable()  # watermark → 12:01:10 − 5 min = 11:56:10

        # Lote 2: llega a las 12:02:30 un evento de las 12:00:40 (después del fin de su
        # ventana, pero antes de que el watermark la cierre) y otro de las 12:07 que empuja
        # el watermark a 12:02.
        fuente.enviar(
            [
                mensaje(evento("evento-0003", 40, valor=5.0), 150, 5, entrega="tardio"),
                mensaje(evento("evento-0006", 420, valor=2.0), 420.5, 6),
            ]
        )
        consulta.processAllAvailable()

        # Lote 3: un evento de las 12:00:50 que llega con la ventana ya cerrada; y empujes.
        fuente.enviar(
            [
                mensaje(evento("evento-0004", 50, valor=100.0), 600, 7, entrega="muy_tardio"),
                mensaje(evento("evento-0007", 840, valor=2.0), 840.5, 8),
            ]
        )
        consulta.processAllAvailable()
        fuente.enviar([mensaje(evento("evento-0008", 1260, valor=2.0), 1260.5, 9)])
        consulta.processAllAvailable()

        filas = spark.sql(
            "select *, date_format(ventana_inicio, \"yyyy-MM-dd'T'HH:mm:ss.SSSXXX\") as inicio "
            "from agg_test where equipo_id = 'MOLINO-01' and sensor = 'vibracion'"
        ).collect()
        por_ventana = {}
        for f in filas:
            clave = f.inicio
            assert clave not in por_ventana, "cada ventana se escribe una sola vez"
            por_ventana[clave] = f

        v1200 = por_ventana[iso(0)]
        assert v1200.n_eventos == 3  # e1, e2 y el tardío; ni el duplicado ni el muy tardío
        assert v1200.n_tardios == 1
        assert v1200.promedio == pytest.approx(3.0)
        assert (v1200.minimo, v1200.maximo) == (1.0, 5.0)

        v1201 = por_ventana[iso(60)]
        assert (v1201.n_eventos, v1201.n_tardios) == (1, 0)
    finally:
        consulta.stop()
