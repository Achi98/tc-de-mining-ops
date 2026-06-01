CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.gold_alertas_sin_senal (
    equipo_id string,
    fecha_evento string,
    tipo_alerta string,
    criticidad_alerta string,
    descripcion string,
    source_type string,
    processing_ts timestamp,
    run_id string,
    process_date string
)
PARTITIONED BY (
    year int,
    month int,
    day int
)
STORED AS PARQUET
LOCATION 's3://tc-de-mining-ops-datalake/gold/alertas_sin_senal/';
