CREATE EXTERNAL TABLE IF NOT EXISTS tc_de_mining_ops.gold_estado_gps_equipos (
    equipo_id string,
    ultima_senal_gps timestamp,
    latitud double,
    longitud double,
    velocidad double,
    estado string,
    source_file string,
    load_ts timestamp,
    run_id string,
    processing_ts timestamp,
    minutos_sin_senal double,
    estado_senal string,
    process_date string
)
PARTITIONED BY (
    year int,
    month int,
    day int
)
STORED AS PARQUET
LOCATION 's3://tc-de-mining-ops-datalake/gold/estado_gps_equipos/';
