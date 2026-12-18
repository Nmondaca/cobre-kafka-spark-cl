-- Generado por scripts/generar_sql_catalogo.py desde simulator/equipos.yaml. No editar a mano.

insert into equipos (equipo_id, tipo_equipo, area, capacidad_tph, es_equipo_produccion) values
    ('CHANCADOR-01', 'chancador', 'chancado', 3000.0, false),
    ('CHANCADOR-02', 'chancador', 'chancado', 3000.0, false),
    ('CORREA-01', 'correa', 'chancado', 3200.0, false),
    ('CORREA-02', 'correa', 'molienda', 3200.0, true),
    ('MOLINO-01', 'molino', 'molienda', 1250.0, false),
    ('MOLINO-02', 'molino', 'molienda', 1250.0, false),
    ('BOMBA-01', 'bomba', 'flotacion', 0.0, false),
    ('BOMBA-02', 'bomba', 'flotacion', 0.0, false);

insert into rangos_sensor (equipo_id, sensor, unidad, media, min_normal, max_normal) values
    ('CHANCADOR-01', 'temperatura', '°C', 55.0, 30.0, 75.0),
    ('CHANCADOR-01', 'vibracion', 'mm/s', 4.5, 0.5, 9.0),
    ('CHANCADOR-01', 'corriente', 'A', 310.0, 150.0, 420.0),
    ('CHANCADOR-02', 'temperatura', '°C', 55.0, 30.0, 75.0),
    ('CHANCADOR-02', 'vibracion', 'mm/s', 4.5, 0.5, 9.0),
    ('CHANCADOR-02', 'corriente', 'A', 310.0, 150.0, 420.0),
    ('CORREA-01', 'vibracion', 'mm/s', 2.1, 0.2, 4.5),
    ('CORREA-01', 'corriente', 'A', 140.0, 60.0, 190.0),
    ('CORREA-01', 'flujo', 't/h', 2400.0, 1200.0, 3100.0),
    ('CORREA-02', 'vibracion', 'mm/s', 2.1, 0.2, 4.5),
    ('CORREA-02', 'corriente', 'A', 140.0, 60.0, 190.0),
    ('CORREA-02', 'flujo', 't/h', 2300.0, 1200.0, 3100.0),
    ('MOLINO-01', 'temperatura', '°C', 62.0, 35.0, 80.0),
    ('MOLINO-01', 'vibracion', 'mm/s', 3.2, 0.5, 7.1),
    ('MOLINO-01', 'corriente', 'A', 820.0, 400.0, 1050.0),
    ('MOLINO-02', 'temperatura', '°C', 62.0, 35.0, 80.0),
    ('MOLINO-02', 'vibracion', 'mm/s', 3.2, 0.5, 7.1),
    ('MOLINO-02', 'corriente', 'A', 820.0, 400.0, 1050.0),
    ('BOMBA-01', 'temperatura', '°C', 48.0, 25.0, 70.0),
    ('BOMBA-01', 'vibracion', 'mm/s', 2.8, 0.3, 6.0),
    ('BOMBA-01', 'corriente', 'A', 95.0, 40.0, 130.0),
    ('BOMBA-01', 'flujo', 'm3/h', 1800.0, 900.0, 2300.0),
    ('BOMBA-02', 'temperatura', '°C', 48.0, 25.0, 70.0),
    ('BOMBA-02', 'vibracion', 'mm/s', 2.8, 0.3, 6.0),
    ('BOMBA-02', 'corriente', 'A', 95.0, 40.0, 130.0),
    ('BOMBA-02', 'flujo', 'm3/h', 1800.0, 900.0, 2300.0);

insert into parametros_faena (faena, ley_media_cu_pct, recuperacion_pct, equipo_produccion) values
    ('Faena Los Andes', 0.62, 86.0, 'CORREA-02');
