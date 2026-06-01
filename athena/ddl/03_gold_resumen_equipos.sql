CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.gold_resumen_equipos (
    equipo_id string,
    ultima_senal_gps timestamp,
    estado_senal string,
    minutos_sin_senal double,
    total_fallas_criticas bigint,
    flag_falla_recurrente int,
    estado string,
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
LOCATION 's3://tc-de-mining-ops-datalake/gold/resumen_equipos/';
