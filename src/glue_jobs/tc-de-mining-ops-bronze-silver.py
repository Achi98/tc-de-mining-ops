#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Glue Job: tc-de-mining-ops-bronze-silver

Capa:
Bronze -> Silver

Parámetros runtime:
--datalake_bucket
--run_id
--execution_mode opcional: auto | batch | gps

Comportamiento:
1. Batch diario:
   - Lee audit/control/landing_bronze/run_id=<run_id>/control.json
   - Identifica source_type y bronze_path
   - Procesa solo mantenimiento o eventos_operativos

2. GPS:
   - Se ejecuta por schedule
   - Procesa solo archivos pendientes de bronze/gps_eventos/

Este job:
- No lee Landing.
- No escribe Bronze.
- No procesa todas las fuentes si solo llegó una.
- Escribe Silver en Parquet particionado por fecha del dato.
- Escribe rejected y métricas de calidad.
- Controla incrementalidad con audit/processed.
"""

import sys
import json
import hashlib
from datetime import datetime, timezone

import boto3

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    trim,
    upper,
    to_date,
    to_timestamp,
    input_file_name,
    current_timestamp,
    when,
    concat_ws,
    count,
    year,
    month,
    dayofmonth,
    coalesce,
)
from pyspark.sql.window import Window


s3 = boto3.client("s3")


# ============================================================
# Argumentos
# ============================================================

def get_arg(name: str, required: bool = False, default=None):
    key = f"--{name}"

    if key in sys.argv:
        return sys.argv[sys.argv.index(key) + 1]

    if required:
        raise ValueError(f"Falta argumento requerido: {key}")

    return default


DATALAKE_BUCKET = get_arg("datalake_bucket", required=True)
RUN_ID = get_arg("run_id", required=True)
EXECUTION_MODE = get_arg("execution_mode", default="auto").lower()


spark = SparkSession.builder.appName("tc-de-mining-ops-bronze-silver").getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")


# ============================================================
# Configuración lógica de fuentes
# ============================================================

SOURCE_CONFIG = {
    "gps_eventos": {
        "bronze_prefix": "bronze/gps_eventos/",
        "silver_path": f"s3://{DATALAKE_BUCKET}/silver/gps_eventos/",
        "rejected_path": f"s3://{DATALAKE_BUCKET}/rejected/gps_eventos/run_id={RUN_ID}/",
        "format": "json",
        "allowed_extensions": [".json", ".jsonl"],
        "dedup_keys": ["equipo_id", "timestamp"],
    },
    "mantenimiento": {
        "bronze_prefix": "bronze/mantenimiento/",
        "silver_path": f"s3://{DATALAKE_BUCKET}/silver/mantenimiento/",
        "rejected_path": f"s3://{DATALAKE_BUCKET}/rejected/mantenimiento/run_id={RUN_ID}/",
        "format": "csv",
        "allowed_extensions": [".csv"],
        "dedup_keys": ["equipo_id", "fecha", "tipo_falla"],
    },
    "eventos_operativos": {
        "bronze_prefix": "bronze/eventos_operativos/",
        "silver_path": f"s3://{DATALAKE_BUCKET}/silver/eventos_operativos/",
        "rejected_path": f"s3://{DATALAKE_BUCKET}/rejected/eventos_operativos/run_id={RUN_ID}/",
        "format": "csv",
        "allowed_extensions": [".csv"],
        "dedup_keys": ["equipo_id", "timestamp", "tipo_evento"],
    },
}


# ============================================================
# Utilidades S3
# ============================================================

def read_json_s3(bucket: str, key: str) -> dict:
    response = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(response["Body"].read().decode("utf-8"))


def put_json_s3(bucket: str, key: str, payload: dict):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def s3_key_exists(bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def s3_prefix_exists(bucket: str, prefix: str) -> bool:
    response = s3.list_objects_v2(
        Bucket=bucket,
        Prefix=prefix,
        MaxKeys=1
    )
    return "Contents" in response


def list_s3_files(bucket: str, prefix: str, allowed_extensions: list[str]) -> list[str]:
    paginator = s3.get_paginator("list_objects_v2")
    files = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if key.endswith("/") or key.endswith("_SUCCESS"):
                continue

            if any(key.lower().endswith(ext) for ext in allowed_extensions):
                files.append(f"s3://{bucket}/{key}")

    return sorted(files)


def processed_marker_key(source_type: str, s3_uri: str) -> str:
    file_hash = hashlib.md5(s3_uri.encode("utf-8")).hexdigest()

    return (
        f"audit/processed/bronze_silver/"
        f"source_type={source_type}/"
        f"file_hash={file_hash}.json"
    )


def is_file_processed(bucket: str, source_type: str, s3_uri: str) -> bool:
    marker_key = processed_marker_key(source_type, s3_uri)
    return s3_key_exists(bucket, marker_key)


def mark_file_processed(bucket: str, source_type: str, s3_uri: str):
    marker_key = processed_marker_key(source_type, s3_uri)

    payload = {
        "run_id": RUN_ID,
        "source_type": source_type,
        "bronze_file": s3_uri,
        "processed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "status": "SUCCESS",
    }

    put_json_s3(bucket, marker_key, payload)


# ============================================================
# Lectura
# ============================================================

def read_bronze_files(source_type: str, paths: list[str]):
    source_format = SOURCE_CONFIG[source_type]["format"]

    if source_format == "csv":
        return (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(paths)
            .withColumn("source_file", input_file_name())
            .withColumn("load_ts", current_timestamp())
            .withColumn("run_id", lit(RUN_ID))
        )

    if source_format == "json":
        return (
            spark.read
            .json(paths)
            .withColumn("source_file", input_file_name())
            .withColumn("load_ts", current_timestamp())
            .withColumn("run_id", lit(RUN_ID))
        )

    raise ValueError(f"Formato no soportado para {source_type}: {source_format}")


def add_missing_columns(df, required_columns: list[str]):
    for column_name in required_columns:
        if column_name not in df.columns:
            df = df.withColumn(column_name, lit(None).cast("string"))
    return df


def safe_count(df) -> int:
    try:
        return df.count()
    except Exception:
        return 0


def parse_timestamp(column_name: str):
    return coalesce(
        to_timestamp(trim(col(column_name)), "yyyy-MM-dd HH:mm:ss"),
        to_timestamp(trim(col(column_name)), "yyyy-MM-dd'T'HH:mm:ss"),
        to_timestamp(trim(col(column_name)), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )


# ============================================================
# Validaciones por fuente
# ============================================================

def transform_gps(df_raw):
    required = ["equipo_id", "timestamp", "latitud", "longitud", "velocidad", "estado"]
    df_raw = add_missing_columns(df_raw, required)

    df = (
        df_raw
        .withColumn("equipo_id", upper(trim(col("equipo_id"))))
        .withColumn("timestamp", parse_timestamp("timestamp"))
        .withColumn("latitud", col("latitud").cast("double"))
        .withColumn("longitud", col("longitud").cast("double"))
        .withColumn("velocidad", col("velocidad").cast("double"))
        .withColumn("estado", upper(trim(col("estado"))))
        .withColumn("processing_ts", current_timestamp())
    )

    df_validated = df.withColumn(
        "validation_error",
        concat_ws(
            " | ",
            when(col("equipo_id").isNull() | (col("equipo_id") == ""), lit("equipo_id inválido")),
            when(col("timestamp").isNull(), lit("timestamp inválido")),
            when(col("latitud").isNull(), lit("latitud inválida")),
            when((col("latitud") < -90) | (col("latitud") > 90), lit("latitud fuera de rango")),
            when(col("longitud").isNull(), lit("longitud inválida")),
            when((col("longitud") < -180) | (col("longitud") > 180), lit("longitud fuera de rango")),
            when(col("velocidad").isNull(), lit("velocidad inválida")),
            when(col("velocidad") < 0, lit("velocidad negativa")),
            when(~col("estado").isin("OPERATIVO", "DETENIDO", "MANTENIMIENTO", "FALLA", "SIN_SEÑAL"), lit("estado inválido")),
        )
    )

    df_invalid = df_validated.filter(col("validation_error") != "")
    df_valid = df_validated.filter(col("validation_error") == "")

    dup_window = Window.partitionBy("equipo_id", "timestamp")
    df_valid = df_valid.withColumn("dup_count", count("*").over(dup_window))

    df_duplicates = (
        df_valid
        .filter(col("dup_count") > 1)
        .withColumn("validation_error", lit("registro duplicado"))
    )

    df_silver = (
        df_valid
        .dropDuplicates(["equipo_id", "timestamp"])
        .drop("dup_count", "validation_error")
        .withColumn("year", year(col("timestamp")))
        .withColumn("month", month(col("timestamp")))
        .withColumn("day", dayofmonth(col("timestamp")))
    )

    return df_silver, df_invalid, df_duplicates


def transform_mantenimiento(df_raw):
    required = ["equipo_id", "fecha", "tipo_falla", "criticidad"]
    df_raw = add_missing_columns(df_raw, required)

    df = (
        df_raw
        .withColumn("equipo_id", upper(trim(col("equipo_id"))))
        .withColumn("fecha", to_date(trim(col("fecha")), "yyyy-MM-dd"))
        .withColumn("tipo_falla", trim(col("tipo_falla")))
        .withColumn("criticidad", upper(trim(col("criticidad"))))
        .withColumn("processing_ts", current_timestamp())
    )

    df_validated = df.withColumn(
        "validation_error",
        concat_ws(
            " | ",
            when(col("equipo_id").isNull() | (col("equipo_id") == ""), lit("equipo_id inválido")),
            when(col("fecha").isNull(), lit("fecha inválida")),
            when(col("tipo_falla").isNull() | (col("tipo_falla") == ""), lit("tipo_falla inválido")),
            when(~col("criticidad").isin("ALTA", "MEDIA", "BAJA"), lit("criticidad inválida")),
        )
    )

    df_invalid = df_validated.filter(col("validation_error") != "")
    df_valid = df_validated.filter(col("validation_error") == "")

    dup_window = Window.partitionBy("equipo_id", "fecha", "tipo_falla")
    df_valid = df_valid.withColumn("dup_count", count("*").over(dup_window))

    df_duplicates = (
        df_valid
        .filter(col("dup_count") > 1)
        .withColumn("validation_error", lit("registro duplicado"))
    )

    df_silver = (
        df_valid
        .dropDuplicates(["equipo_id", "fecha", "tipo_falla"])
        .drop("dup_count", "validation_error")
        .withColumn("year", year(col("fecha")))
        .withColumn("month", month(col("fecha")))
        .withColumn("day", dayofmonth(col("fecha")))
    )

    return df_silver, df_invalid, df_duplicates


def transform_eventos_operativos(df_raw):
    required = ["equipo_id", "timestamp", "tipo_evento", "estado", "descripcion"]
    df_raw = add_missing_columns(df_raw, required)

    df = (
        df_raw
        .withColumn("equipo_id", upper(trim(col("equipo_id"))))
        .withColumn("timestamp", parse_timestamp("timestamp"))
        .withColumn("tipo_evento", upper(trim(col("tipo_evento"))))
        .withColumn("estado", upper(trim(col("estado"))))
        .withColumn("descripcion", trim(col("descripcion")))
        .withColumn("processing_ts", current_timestamp())
    )

    df_validated = df.withColumn(
        "validation_error",
        concat_ws(
            " | ",
            when(col("equipo_id").isNull() | (col("equipo_id") == ""), lit("equipo_id inválido")),
            when(col("timestamp").isNull(), lit("timestamp inválido")),
            when(col("tipo_evento").isNull() | (col("tipo_evento") == ""), lit("tipo_evento inválido")),
            when(~col("estado").isin("OPERATIVO", "DETENIDO", "MANTENIMIENTO", "FALLA", "SIN_SEÑAL"), lit("estado inválido")),
        )
    )

    df_invalid = df_validated.filter(col("validation_error") != "")
    df_valid = df_validated.filter(col("validation_error") == "")

    dup_window = Window.partitionBy("equipo_id", "timestamp", "tipo_evento")
    df_valid = df_valid.withColumn("dup_count", count("*").over(dup_window))

    df_duplicates = (
        df_valid
        .filter(col("dup_count") > 1)
        .withColumn("validation_error", lit("registro duplicado"))
    )

    df_silver = (
        df_valid
        .dropDuplicates(["equipo_id", "timestamp", "tipo_evento"])
        .drop("dup_count", "validation_error")
        .withColumn("year", year(col("timestamp")))
        .withColumn("month", month(col("timestamp")))
        .withColumn("day", dayofmonth(col("timestamp")))
    )

    return df_silver, df_invalid, df_duplicates


# ============================================================
# Escritura Silver / Rejected / Audit
# ============================================================

def write_silver(source_type: str, df_silver):
    silver_path = SOURCE_CONFIG[source_type]["silver_path"]

    if safe_count(df_silver) == 0:
        return 0

    (
        df_silver.write
        .mode("append")
        .partitionBy("year", "month", "day")
        .parquet(silver_path)
    )

    return safe_count(df_silver)


def write_rejected(source_type: str, df_invalid, df_duplicates):
    rejected_path = SOURCE_CONFIG[source_type]["rejected_path"]

    invalid_count = safe_count(df_invalid)
    duplicate_count = safe_count(df_duplicates)

    if invalid_count > 0:
        (
            df_invalid.write
            .mode("overwrite")
            .parquet(f"{rejected_path}/invalid/")
        )

    if duplicate_count > 0:
        (
            df_duplicates.write
            .mode("overwrite")
            .parquet(f"{rejected_path}/duplicates/")
        )

    return invalid_count, duplicate_count


def write_metrics(source_type: str, total: int, valid: int, rejected: int, duplicates: int):
    metrics = [{
        "run_id": RUN_ID,
        "job_name": "tc-de-mining-ops-bronze-silver",
        "source_type": source_type,
        "total_records": int(total),
        "valid_records": int(valid),
        "rejected_records": int(rejected),
        "duplicate_records": int(duplicates),
        "processing_ts_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }]

    output_path = (
        f"s3://{DATALAKE_BUCKET}/audit/quality_metrics/"
        f"bronze_silver/run_id={RUN_ID}/source_type={source_type}/"
    )

    spark.createDataFrame(metrics).coalesce(1).write.mode("overwrite").json(output_path)


def write_control(processed_summary: list[dict]):
    control = {
        "run_id": RUN_ID,
        "job_name": "tc-de-mining-ops-bronze-silver",
        "execution_mode": EXECUTION_MODE,
        "status": "SUCCESS",
        "processed_sources": processed_summary,
        "processed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    control_key = f"audit/control/bronze_silver/run_id={RUN_ID}/control.json"

    put_json_s3(
        bucket=DATALAKE_BUCKET,
        key=control_key,
        payload=control
    )


# ============================================================
# Plan de ejecución
# ============================================================

def get_batch_plan_from_landing_control():
    control_key = f"audit/control/landing_bronze/run_id={RUN_ID}/control.json"

    if not s3_key_exists(DATALAKE_BUCKET, control_key):
        return None

    control = read_json_s3(DATALAKE_BUCKET, control_key)

    source_type = control["source_type"]
    bronze_path = control["bronze_path"]
    process_date = control.get("process_date")

    return {
        "execution_mode": "batch",
        "source_type": source_type,
        "paths": [bronze_path],
        "process_date": process_date,
    }


def get_gps_plan_from_pending_files():
    source_type = "gps_eventos"
    config = SOURCE_CONFIG[source_type]

    bronze_files = list_s3_files(
        bucket=DATALAKE_BUCKET,
        prefix=config["bronze_prefix"],
        allowed_extensions=config["allowed_extensions"],
    )

    pending_files = [
        file_path for file_path in bronze_files
        if not is_file_processed(DATALAKE_BUCKET, source_type, file_path)
    ]

    return {
        "execution_mode": "gps",
        "source_type": source_type,
        "paths": pending_files,
        "process_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    }


def build_execution_plan():
    if EXECUTION_MODE == "batch":
        plan = get_batch_plan_from_landing_control()
        if plan is None:
            raise RuntimeError(
                f"No existe control de landing-bronze para run_id={RUN_ID}. "
                "No se puede ejecutar modo batch."
            )
        return [plan]

    if EXECUTION_MODE == "gps":
        return [get_gps_plan_from_pending_files()]

    if EXECUTION_MODE == "auto":
        batch_plan = get_batch_plan_from_landing_control()

        if batch_plan is not None:
            return [batch_plan]

        raise RuntimeError(
            "Modo auto no encontró control de landing-bronze. "
            "Para GPS usa --execution_mode gps."
        )

    raise ValueError("execution_mode inválido. Valores permitidos: auto | batch | gps")


# ============================================================
# Proceso por plan
# ============================================================

def process_plan(plan: dict):
    source_type = plan["source_type"]
    paths = plan["paths"]

    print("=" * 90)
    print(f"Procesando source_type : {source_type}")
    print(f"execution_mode         : {plan['execution_mode']}")
    print(f"archivos a procesar    : {len(paths)}")
    print("=" * 90)

    if not paths:
        return {
            "source_type": source_type,
            "execution_mode": plan["execution_mode"],
            "status": "NO_PENDING_FILES",
            "processed_files": 0,
            "total_records": 0,
            "valid_records": 0,
            "rejected_records": 0,
            "duplicate_records": 0,
        }

    df_raw = read_bronze_files(source_type, paths)

    if source_type == "gps_eventos":
        df_silver, df_invalid, df_duplicates = transform_gps(df_raw)
    elif source_type == "mantenimiento":
        df_silver, df_invalid, df_duplicates = transform_mantenimiento(df_raw)
    elif source_type == "eventos_operativos":
        df_silver, df_invalid, df_duplicates = transform_eventos_operativos(df_raw)
    else:
        raise ValueError(f"Fuente no soportada: {source_type}")

    total_records = safe_count(df_raw)
    valid_records = safe_count(df_silver)
    rejected_records, duplicate_records = write_rejected(source_type, df_invalid, df_duplicates)
    written_records = write_silver(source_type, df_silver)

    for path in paths:
        mark_file_processed(DATALAKE_BUCKET, source_type, path)

    write_metrics(
        source_type=source_type,
        total=total_records,
        valid=written_records,
        rejected=rejected_records,
        duplicates=duplicate_records,
    )

    return {
        "source_type": source_type,
        "execution_mode": plan["execution_mode"],
        "status": "SUCCESS",
        "processed_files": len(paths),
        "total_records": total_records,
        "valid_records": valid_records,
        "written_records": written_records,
        "rejected_records": rejected_records,
        "duplicate_records": duplicate_records,
    }


def main():
    print("=" * 90)
    print("Inicio Bronze -> Silver")
    print(f"datalake_bucket : {DATALAKE_BUCKET}")
    print(f"run_id          : {RUN_ID}")
    print(f"execution_mode  : {EXECUTION_MODE}")
    print("=" * 90)

    execution_plan = build_execution_plan()

    processed_summary = []

    for plan in execution_plan:
        summary = process_plan(plan)
        processed_summary.append(summary)

    write_control(processed_summary)

    print("Bronze -> Silver finalizado correctamente")
    spark.stop()


if __name__ == "__main__":
    main()