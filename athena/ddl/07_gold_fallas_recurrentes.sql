CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.gold_fallas_recurrentes (
    equipo_id string,
    total_fallas_criticas bigint,
    flag_falla_recurrente int,
    nivel_alerta string,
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
LOCATION 's3://tc-de-mining-ops-datalake/gold/fallas_recurrentes/';
