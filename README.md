# P2.2 Minería: sensores en streaming con Kafka y Spark (100 % local)

Pipeline de streaming de punta a punta para sensores de una faena de cobre, armado solo con
herramientas open source que corren en Docker:

**simulador → Redpanda (API de Kafka) → Spark Structured Streaming 4.3 → TimescaleDB → Grafana**

Es la variante local de P2 (Apache Beam / Dataflow en GCP). Reutiliza su simulador, su catálogo de
equipos y sus reglas de detección ([comun/detector.py](comun/detector.py)); cambia todo lo que
es streaming, para comparar los dos modelos.

> **Estado: armado sin ejecutar.** El código y la configuración están completos y pasan ruff,
> los tests sin Spark y `docker compose config`, pero el stack todavía no se ha levantado ni se
> han corrido los tests de Spark. Ver [Primera ejecución](#primera-ejecución-qué-verificar).

## Arquitectura

```mermaid
flowchart LR
    SIM[Simulador Python] -->|key = equipo_id, headers| K[(Redpanda<br/>tópico sensores<br/>3 particiones)]
    K --> Q1[Q1 raw<br/>parseo y validación]
    K --> Q2[Q2 ventanas<br/>dedup + ventana 1 min<br/>append con watermark]
    K --> Q3[Q3 alertas<br/>dedup + applyInPandasWithState]
    Q1 -->|ON CONFLICT DO NOTHING| RAW[(raw_eventos<br/>eventos_invalidos DLQ)]
    Q2 -->|UPSERT| AGG[(agg_sensores_1min)]
    Q3 -->|ON CONFLICT DO NOTHING| AL[(alertas)]
    Q3 --> KA[(tópico alertas)] --> NOT[Notificador<br/>Slack o log]
    RAW --> CAGG[(cagg_sensores_1min<br/>agregado continuo)]
    subgraph TimescaleDB
        RAW
        AGG
        AL
        CAGG
        V[vistas de negocio:<br/>disponibilidad, producción,<br/>descartados, evaluación]
    end
    PC[Precio del cobre<br/>mindicador.cl] --> V
    TimescaleDB --> G[Grafana<br/>dashboard aprovisionado]
```

| Pieza | Archivo |
|---|---|
| Simulador (pico, escalón, deriva, detenciones, tardíos, duplicados, inválidos) | [simulator/](simulator/) |
| Reglas de detección (umbral + z-score EWMA), sin Spark | [comun/detector.py](comun/detector.py) |
| Parseo, validación, DLQ y ventanas | [streaming/transformaciones.py](streaming/transformaciones.py) |
| Detección con estado por (equipo, sensor) | [streaming/anomalias.py](streaming/anomalias.py) |
| Escrituras idempotentes (foreachBatch) | [streaming/salidas.py](streaming/salidas.py) |
| Arranque de las tres consultas | [streaming/app.py](streaming/app.py) |
| Esquema, hypertables, agregado continuo y vistas | [sql/init/01_esquema.sql](sql/init/01_esquema.sql) |
| Dashboard | [grafana/dashboards/mineria.json](grafana/dashboards/mineria.json) |
| Orquestación | [docker-compose.yaml](docker-compose.yaml) |

## Decisiones técnicas

- **Tres consultas en vez de una.** Spark 4.3 no permite encadenar operadores con estado en modo
  update, ni poner otro operador con estado después de `applyInPandasWithState`. Cada consulta
  tiene su checkpoint y exactly-once propio; el costo es leer el tópico tres veces.
- **Deduplicación en dos lugares.** En la base (Q1, `ON CONFLICT (event_id, ts_evento)`), sin
  estado ni límite de atraso; y en Spark (Q2 y Q3, `dropDuplicatesWithinWatermark`), porque un
  duplicado inflaría los conteos y repetiría alertas.
- **Ventanas en modo append.** Cada ventana se escribe una vez, cuando el watermark la cierra
  (~6 min de atraso con tolerancia de 5 min). Para el dashboard en vivo, un agregado continuo de
  TimescaleDB entrega el resultado provisional; el panel "provisional vs. final" compara ambos.
- **Escrituras idempotentes.** UPSERT u `ON CONFLICT DO NOTHING` con claves deterministas
  (la DLQ usa partición + offset de Kafka): exactly-once efectivo en la base. El tópico de
  alertas es at-least-once y el notificador absorbe repeticiones con una ventana de silencio.
- **Redpanda** en vez de Apache Kafka (un binario, sin KRaft, memoria acotada; mismo protocolo)
  y **TimescaleDB** en vez de ClickHouse (Postgres con UPSERT, hypertables, compresión,
  retención y agregados continuos, menos memoria).

### Decisiones de la revisión del 18-12-2026

| Decisión | Por qué | Alternativas consideradas |
|---|---|---|
| Las consultas del dashboard sobre `raw_eventos` filtran también por `ts_evento` | `raw_eventos` es una hypertable particionada por `ts_evento`; filtrar solo por `ts_ingesta` (sin índice) obliga a revisar todos los chunks, incluidos los comprimidos. Con la cota de 1 día TimescaleDB excluye chunks. Los eventos llegan a lo más 15 min tarde, así que la cota no pierde filas | Índice sobre `ts_ingesta` (más escritura y espacio en cada insert); dejarlo igual (escala mal con 30 días de retención) |
| Tests de la función de estado sin JVM, con un `GroupState` falso | La lógica de estado (tupla, orden por llegada, esquema de salida) se prueba en segundos en cualquier equipo, incluido Windows sin winutils; el test de Spark sigue cubriendo la integración | Solo el test de Spark en Docker (lento y hoy sin ejecutar) |
| `.gitattributes` con `eol=lf` | Los archivos se copian a imágenes Linux; el fin de línea no debe depender de `core.autocrlf` de cada equipo | Confiar en la configuración local de git |
| `build` también en el servicio `tests` | `docker compose --profile tests run --rm tests` funciona aunque la imagen de Spark no se haya construido antes | Documentar que hay que hacer `build spark` primero |
| `PLAN.md` fuera del repositorio (`.git/info/exclude`) | Tiene notas privadas de planificación; lo público queda en este README | Publicarlo completo |

## Cómo ejecutarlo

Requisitos: Docker Desktop con ~7,5 GB asignados y [uv](https://docs.astral.sh/uv/) para el
desarrollo local.

```powershell
copy .env.example .env                        # opcional: nada es obligatorio
docker compose up -d --build                  # 1.ª vez: descarga imágenes y el conector de Kafka
docker compose logs -f spark                  # ver los micro-batches
# Grafana: http://localhost:3000 (admin/admin) · Spark UI: http://localhost:4040
docker compose --profile consola up -d        # opcional: Redpanda Console en http://localhost:8080
docker compose down                           # agregar -v para borrar datos y checkpoints
```

Tests:

```powershell
uv sync
uv run ruff check . ; uv run ruff format --check .
uv run pytest -m "not spark"                  # simulador, detector, función de estado, SQL del catálogo
docker compose --profile tests run --rm tests # todo, con Spark (en Windows falta winutils)
```

Evaluación offline de la detección contra las anomalías inyectadas:

```powershell
uv run python -m scripts.evaluar_deteccion --horas 24 --semilla 42
```

## Memoria

Límites del `docker-compose.yaml` (equipo de 16 GB con ~7,5 GB para Docker):

| Servicio | Límite |
|---|---|
| Redpanda (`--memory 1G`) | 1,5 GB |
| Spark (driver local, heap 1,5 GB) | 2,5 GB |
| TimescaleDB | 768 MB |
| Grafana, simulador, notificador | ~640 MB |
| **Total** | **~5,4 GB de techo** (uso típico esperado: 3–4 GB) |

No conviene tener levantados al mismo tiempo otros stacks pesados (Airflow, otras bases).

## Primera ejecución: qué verificar

1. **Tests de Spark** (`docker compose --profile tests run --rm tests`), sobre todo
   `test_streaming_ventanas.py`: que el watermark cierre las ventanas como se espera en append.
2. **Descarga del conector** `spark-sql-kafka-0-10_2.13:4.3.0` desde Maven (queda en el volumen
   `spark-ivy`).
3. **Q3**: que Spark acepte `applyInPandasWithState` después de `dropDuplicatesWithinWatermark`
   en modo append al iniciar la consulta.
4. **Redpanda**: healthcheck (`rpk cluster health`) y listeners (`redpanda:9092` dentro de la red,
   `localhost:19092` desde el host).
5. **Grafana**: que cargue el datasource `grafana-postgresql-datasource` y que los paneles no
   tengan errores de SQL.
6. **Memoria real** con `docker stats`, en especial Spark (heap + RocksDB + workers de Python).

## Pendientes

- Primera ejecución y ajustes.
- Medir eventos/s, latencia p50/p95, tasa de detección en vivo (`v_evaluacion_deteccion`) y
  descartados por watermark.
- Comparación con P2 (misma semilla y tasas) y capturas del dashboard.
