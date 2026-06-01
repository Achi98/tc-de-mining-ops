CREATE OR REPLACE VIEW tc_de_mining_ops.vw_hot_gps_estado_operativo AS
SELECT
    equipo_id,
    ultima_senal_gps,
    latitud,
    longitud,
    velocidad,
    estado_operativo,
    date_diff(
        'minute',
        ultima_senal_gps,
        CAST(current_timestamp AS timestamp)
    ) AS minutos_sin_senal,
    CASE
        WHEN date_diff(
            'minute',
            ultima_senal_gps,
            CAST(current_timestamp AS timestamp)
        ) > 10 THEN 'SIN_SEÑAL'
        ELSE 'OK'
    END AS estado_senal,
    ingestion_ts_utc,
    fecha_actualizacion_utc,
    source,
    lambda_name
FROM tc_de_mining_ops.hot_gps_estado_actual;
