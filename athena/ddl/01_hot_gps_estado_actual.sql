CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.hot_gps_estado_actual (
    equipo_id string,
    ultima_senal_gps timestamp,
    latitud double,
    longitud double,
    velocidad double,
    estado_operativo string,
    ingestion_ts_utc string,
    fecha_actualizacion_utc string,
    source string,
    lambda_name string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://tc-de-mining-ops-datalake/hot/gps_estado_actual/';
