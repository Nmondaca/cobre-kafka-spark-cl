-- Esquema de TimescaleDB. Se ejecuta una sola vez, al crear el volumen de la base
-- (docker-entrypoint-initdb.d). Para recrearlo: docker compose down -v.

create extension if not exists timescaledb;

-- ---------------------------------------------------------------------------
-- Tablas que escribe Spark
-- ---------------------------------------------------------------------------

-- Lecturas válidas. En una hypertable, toda restricción única debe incluir la columna de
-- partición: por eso la clave es (event_id, ts_evento). Un duplicado trae el mismo ts_evento.
create table raw_eventos (
    event_id          text             not null,
    equipo_id         text             not null,
    tipo_equipo       text             not null,
    sensor            text             not null,
    valor             double precision not null,
    unidad            text             not null,
    ts_evento         timestamptz      not null,  -- tiempo de evento
    ts_envio          timestamptz      not null,
    ts_llegada        timestamptz      not null,  -- timestamp del mensaje en Kafka
    ts_ingesta        timestamptz      not null default now(),  -- tiempo de procesamiento
    etiqueta_anomalia text,  -- solo evaluación: anomalía inyectada por el simulador
    anomalia_id       text,  -- solo evaluación
    entrega_simulada  text,  -- solo evaluación: normal, tardio, muy_tardio o duplicado
    primary key (event_id, ts_evento)
);
select create_hypertable('raw_eventos', by_range('ts_evento', interval '1 day'));
create index on raw_eventos (equipo_id, sensor, ts_evento desc);
select add_retention_policy('raw_eventos', interval '30 days');
alter table raw_eventos set (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'equipo_id, sensor'
);
select add_compression_policy('raw_eventos', interval '2 days');

-- Dead-letter queue: la posición en Kafka identifica el mensaje y hace idempotente la carga
create table eventos_invalidos (
    payload         text        not null,
    atributos       jsonb       not null,
    error           text        not null,
    kafka_particion int         not null,
    kafka_offset    bigint      not null,
    ts_llegada      timestamptz not null,
    ts_ingesta      timestamptz not null default now(),
    primary key (kafka_particion, kafka_offset)
);

-- Ventanas cerradas por el watermark de Spark (modo append: una fila final por ventana)
create table agg_sensores_1min (
    ventana_inicio timestamptz      not null,
    ventana_fin    timestamptz      not null,
    equipo_id      text             not null,
    sensor         text             not null,
    n_eventos      int              not null,
    promedio       double precision not null,
    minimo         double precision not null,
    maximo         double precision not null,
    n_tardios      int              not null,  -- llegaron después del fin de su ventana
    lote_spark     bigint           not null,  -- micro-batch que la escribió
    actualizado_en timestamptz      not null default now(),
    primary key (ventana_inicio, equipo_id, sensor)
);
select create_hypertable('agg_sensores_1min', by_range('ventana_inicio', interval '7 days'));

create table alertas (
    alerta_id    text             not null,
    ts           timestamptz      not null,
    ts_deteccion timestamptz      not null,
    equipo_id    text             not null,
    sensor       text             not null,
    valor        double precision not null,
    regla        text             not null check (regla in ('umbral', 'zscore')),
    severidad    text             not null check (severidad in ('media', 'alta')),
    zscore       double precision,
    limite       double precision,
    event_id     text             not null,
    primary key (alerta_id, ts)
);
select create_hypertable('alertas', by_range('ts', interval '7 days'));

-- ---------------------------------------------------------------------------
-- Datos de referencia (02_catalogo.sql) y precio del cobre (scripts/cargar_precio_cobre.py)
-- ---------------------------------------------------------------------------

create table equipos (
    equipo_id            text primary key,
    tipo_equipo          text             not null,
    area                 text             not null,
    capacidad_tph        double precision not null,
    es_equipo_produccion boolean          not null
);

create table rangos_sensor (
    equipo_id  text references equipos,
    sensor     text,
    unidad     text             not null,
    media      double precision not null,
    min_normal double precision not null,
    max_normal double precision not null,
    primary key (equipo_id, sensor)
);

create table parametros_faena (
    faena             text primary key,
    ley_media_cu_pct  double precision not null,
    recuperacion_pct  double precision not null,
    equipo_produccion text             not null references equipos
);

create table precio_cobre (
    fecha         date primary key,
    precio_usd_lb double precision not null,
    fuente        text             not null,
    cargado_en    timestamptz      not null default now()
);

-- ---------------------------------------------------------------------------
-- Agregado continuo de TimescaleDB: la vista "provisional" en vivo
-- ---------------------------------------------------------------------------
-- Spark escribe agg_sensores_1min recién cuando el watermark cierra la ventana (minutos de
-- espera). Para el dashboard en vivo, TimescaleDB agrega raw_eventos por minuto y, con
-- materialized_only = false, combina lo materializado con lo más reciente al consultar.
-- Comparar ambas es el ejercicio: resultado final (Spark) vs. resultado provisional (base).
create materialized view cagg_sensores_1min
with (timescaledb.continuous, timescaledb.materialized_only = false) as
select
    time_bucket('1 minute', ts_evento) as minuto,
    equipo_id,
    sensor,
    avg(valor)  as promedio,
    min(valor)  as minimo,
    max(valor)  as maximo,
    count(*)    as n_eventos
from raw_eventos
group by 1, 2, 3
with no data;

select add_continuous_aggregate_policy(
    'cagg_sensores_1min',
    start_offset      => interval '1 hour',
    end_offset        => interval '1 minute',
    schedule_interval => interval '1 minute'
);

-- ---------------------------------------------------------------------------
-- Vistas de negocio (equivalen a los modelos dbt de P2)
-- ---------------------------------------------------------------------------

-- Disponibilidad diaria: minutos con corriente sobre el mínimo normal / minutos con datos
create view v_disponibilidad_diaria as
select
    (a.ventana_inicio at time zone 'America/Santiago')::date as fecha,
    a.equipo_id,
    count(*)                                                 as minutos_con_datos,
    count(*) filter (where a.promedio >= r.min_normal)       as minutos_operando,
    count(*) filter (where a.promedio < r.min_normal)        as minutos_detenido,
    (count(*) filter (where a.promedio >= r.min_normal))::double precision
        / nullif(count(*), 0)                                as disponibilidad,
    sum(a.n_tardios)                                         as eventos_tardios
from agg_sensores_1min as a
join rangos_sensor as r on r.equipo_id = a.equipo_id and r.sensor = a.sensor
where a.sensor = 'corriente'
group by 1, 2;

-- Valor producido diario:
--   toneladas       = Σ (flujo promedio del minuto en t/h ÷ 60) en la correa de producción
--   cobre fino (lb) = toneladas × ley × recuperación × 2.204,62 lb/t
--   valor (USD)     = cobre fino × último precio del cobre publicado a esa fecha
-- La ley varía por día de forma determinista (±10 % en torno a la media).
create view v_produccion_diaria as
with toneladas as (
    select
        (a.ventana_inicio at time zone 'America/Santiago')::date as fecha,
        sum(a.promedio / 60)                                     as toneladas,
        count(*)                                                 as minutos_con_datos
    from agg_sensores_1min as a
    join parametros_faena as p on p.equipo_produccion = a.equipo_id
    where a.sensor = 'flujo'
    group by 1
),
con_ley as (
    select
        t.*,
        p.ley_media_cu_pct * (0.9 + 0.2 * (abs(hashtext(t.fecha::text)) % 1000) / 1000.0)
            as ley_cu_pct,
        p.recuperacion_pct
    from toneladas as t
    cross join parametros_faena as p
)
select
    l.fecha,
    l.toneladas,
    l.minutos_con_datos,
    l.ley_cu_pct,
    l.recuperacion_pct,
    l.toneladas * l.ley_cu_pct / 100 * l.recuperacion_pct / 100 * 2204.62 as cobre_fino_lb,
    c.precio_usd_lb,
    c.fecha as fecha_precio,
    l.toneladas * l.ley_cu_pct / 100 * l.recuperacion_pct / 100 * 2204.62 * c.precio_usd_lb
        as valor_producido_usd
from con_ley as l
left join lateral (
    -- Join "as of": el último precio publicado (la BML no publica fines de semana ni feriados)
    select pc.fecha, pc.precio_usd_lb
    from precio_cobre as pc
    where pc.fecha <= l.fecha and pc.fecha >= l.fecha - 7
    order by pc.fecha desc
    limit 1
) as c on true;

-- Eventos que están en raw pero quedaron fuera del agregado de Spark (llegaron después del
-- watermark). Se compara por ventana ya cerrada; las ventanas abiertas se excluyen.
create view v_descartados_por_watermark as
with raw as (
    select time_bucket('1 minute', ts_evento) as ventana_inicio, equipo_id, sensor,
           count(*) as n_raw
    from raw_eventos
    group by 1, 2, 3
)
select
    r.ventana_inicio,
    r.equipo_id,
    r.sensor,
    r.n_raw,
    coalesce(a.n_eventos, 0)          as n_agregados,
    r.n_raw - coalesce(a.n_eventos, 0) as n_descartados
from raw as r
left join agg_sensores_1min as a using (ventana_inicio, equipo_id, sensor)
where r.ventana_inicio < (select max(ventana_inicio) from agg_sensores_1min)
  and r.n_raw <> coalesce(a.n_eventos, 0);

-- Evaluación de la detección contra lo que inyectó el simulador (por episodio)
create view v_evaluacion_deteccion as
with episodios as (
    select anomalia_id, etiqueta_anomalia as tipo, equipo_id, sensor,
           min(ts_evento) as inicio, max(ts_evento) as fin
    from raw_eventos
    where anomalia_id is not null and etiqueta_anomalia <> 'detencion'
    group by 1, 2, 3, 4
)
select
    e.tipo,
    count(*)                                              as episodios,
    count(*) filter (where d.primera_alerta is not null) as detectados,
    round(avg(extract(epoch from d.primera_alerta - e.inicio))::numeric, 1)
                                                          as demora_media_s
from episodios as e
left join lateral (
    select min(al.ts) as primera_alerta
    from alertas as al
    where al.equipo_id = e.equipo_id and al.sensor = e.sensor
      and al.ts between e.inicio and e.fin + interval '60 seconds'
) as d on true
group by e.tipo;
