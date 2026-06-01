CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.gold_indicadores_operativos (
    total_equipos_con_gps bigint,
    total_equipos_sin_senal bigint,
    total_equipos_ok bigint,
    total_mantenimientos bigint,
    equipos_con_mantenimiento bigint,
    total_fallas_criticas bigint,
    total_fallas_medias bigint,
    total_fallas_bajas bigint,
    total_equipos_falla_recurrente bigint,
    total_eventos_operativos bigint,
    equipos_con_eventos bigint,
    total_eventos_falla bigint,
    total_eventos_detenidos bigint,
    total_eventos_mantenimiento bigint,
    total_eventos_operativo bigint,
    processing_ts timestamp,
    run_id string,
    process_date string
)
PARTITIONED BY (
    year int,
    month int,
    day int,
    source_type string
)
STORED AS PARQUET
LOCATION 's3://tc-de-mining-ops-datalake/gold/indicadores_operativos/';
