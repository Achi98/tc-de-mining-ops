#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Glue Job: tc-de-mining-ops-silver-gold

Capa:
Silver -> Gold

Parámetros runtime:
--datalake_bucket
--run_id
--execution_mode opcional: auto | batch | gps
--sns_topic_arn opcional

Este job:
- No lee Landing.
- No lee Bronze.
- Lee datos limpios desde Silver.
- Lee el control generado por Bronze -> Silver.
- Procesa solo la fuente afectada:
  - gps_eventos
  - mantenimiento
  - eventos_operativos
- Aplica reglas de negocio.
- Genera tablas Gold en Parquet para Athena / QuickSight.
- Envía notificación SNS si se generan alertas.
"""

import sys
import json
from datetime import datetime, timezone

import boto3

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    count,
    countDistinct,
    sum as spark_sum,
    when,
    current_timestamp,
    concat_ws,
    unix_timestamp,
    row_number,
    desc,
    round as spark_round,
)
from pyspark.sql.window import Window


s3 = boto3.client("s3")
sns = boto3.client("sns")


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
SNS_TOPIC_ARN = get_arg("sns_topic_arn", default=None)


spark = SparkSession.builder.appName("tc-de-mining-ops-silver-gold").getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")


# ============================================================
# Rutas Silver y Gold
# ============================================================

SILVER_PATHS = {
    "gps_eventos": f"s3://{DATALAKE_BUCKET}/silver/gps_eventos/",
    "mantenimiento": f"s3://{DATALAKE_BUCKET}/silver/mantenimiento/",
    "eventos_operativos": f"s3://{DATALAKE_BUCKET}/silver/eventos_operativos/",
}

GOLD_PATHS = {
    "fallas_recurrentes": f"s3://{DATALAKE_BUCKET}/gold/fallas_recurrentes/",
    "estado_gps_equipos": f"s3://{DATALAKE_BUCKET}/gold/estado_gps_equipos/",
    "alertas_sin_senal": f"s3://{DATALAKE_BUCKET}/gold/alertas_sin_senal/",
    "alertas_operativas": f"s3://{DATALAKE_BUCKET}/gold/alertas_operativas/",
    "indicadores_operativos": f"s3://{DATALAKE_BUCKET}/gold/indicadores_operativos/",
    "resumen_equipos": f"s3://{DATALAKE_BUCKET}/gold/resumen_equipos/",
}


# ============================================================
# Utilidades S3 / Spark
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
        MaxKeys=1,
    )

    return "Contents" in response


def silver_exists(source_type: str) -> bool:
    prefix = f"silver/{source_type}/"
    return s3_prefix_exists(DATALAKE_BUCKET, prefix)


def safe_count(df) -> int:
    try:
        return df.count()
    except Exception:
        return 0


def add_process_partition(df, process_date: str):
    process_dt = datetime.strptime(process_date, "%Y-%m-%d")

    return (
        df
        .withColumn("process_date", lit(process_date))
        .withColumn("year", lit(process_dt.year))
        .withColumn("month", lit(process_dt.month))
        .withColumn("day", lit(process_dt.day))
    )


def write_gold(df, path: str, partition_cols: list[str]) -> int:
    record_count = safe_count(df)

    if record_count == 0:
        return 0

    (
        df.write
        .mode("overwrite")
        .partitionBy(*partition_cols)
        .parquet(path)
    )

    return record_count


def get_current_process_date() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# ============================================================
# Lectura de controles
# ============================================================

def read_bronze_silver_control() -> dict:
    control_key = f"audit/control/bronze_silver/run_id={RUN_ID}/control.json"

    if not s3_key_exists(DATALAKE_BUCKET, control_key):
        raise RuntimeError(
            f"No existe control de Bronze -> Silver para run_id={RUN_ID}. "
            f"Ruta esperada: s3://{DATALAKE_BUCKET}/{control_key}"
        )

    return read_json_s3(DATALAKE_BUCKET, control_key)


def get_process_date_from_controls(bronze_silver_control: dict) -> str:
    if bronze_silver_control.get("process_date"):
        return bronze_silver_control["process_date"]

    landing_control_key = f"audit/control/landing_bronze/run_id={RUN_ID}/control.json"

    if s3_key_exists(DATALAKE_BUCKET, landing_control_key):
        landing_control = read_json_s3(DATALAKE_BUCKET, landing_control_key)

        if landing_control.get("process_date"):
            return landing_control["process_date"]

    return get_current_process_date()


def build_execution_sources(bronze_silver_control: dict) -> list[str]:
    processed_sources = bronze_silver_control.get("processed_sources", [])

    if EXECUTION_MODE == "gps":
        return ["gps_eventos"]

    sources = []

    for item in processed_sources:
        source_type = item.get("source_type")
        status = item.get("status")
        processed_files = int(item.get("processed_files", 0))

        if source_type not in ["gps_eventos", "mantenimiento", "eventos_operativos"]:
            continue

        if EXECUTION_MODE in ["batch", "auto"]:
            if status == "SUCCESS" and processed_files > 0:
                sources.append(source_type)

    if not sources and EXECUTION_MODE in ["auto", "batch"]:
        print("No hay fuentes con archivos procesados en Bronze -> Silver.")

    return sorted(list(set(sources)))


# ============================================================
# Reglas Gold: GPS
# ============================================================

def get_latest_gps_by_equipo():
    if not silver_exists("gps_eventos"):
        return None

    df_gps = spark.read.parquet(SILVER_PATHS["gps_eventos"])

    window = Window.partitionBy("equipo_id").orderBy(desc("timestamp"))

    df_latest = (
        df_gps
        .withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    df_estado = (
        df_latest
        .withColumn(
            "minutos_sin_senal",
            spark_round(
                (unix_timestamp(current_timestamp()) - unix_timestamp(col("timestamp"))) / 60,
                2,
            )
        )
        .withColumn(
            "estado_senal",
            when(col("minutos_sin_senal") > 10, lit("SIN_SEÑAL"))
            .otherwise(lit("OK"))
        )
        .withColumnRenamed("timestamp", "ultima_senal_gps")
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    return df_estado


def process_gold_gps(process_date: str) -> dict:
    df_estado = get_latest_gps_by_equipo()

    if df_estado is None:
        return {
            "source_type": "gps_eventos",
            "status": "NO_SILVER_DATA",
            "gold_outputs": [],
        }

    df_estado_gold = add_process_partition(df_estado, process_date)

    estado_records = write_gold(
        df=df_estado_gold,
        path=GOLD_PATHS["estado_gps_equipos"],
        partition_cols=["year", "month", "day"],
    )

    df_alertas_sin_senal = (
        df_estado
        .filter(col("estado_senal") == "SIN_SEÑAL")
        .select(
            col("equipo_id"),
            col("ultima_senal_gps").cast("string").alias("fecha_evento"),
            lit("PERDIDA_SENAL_GPS").alias("tipo_alerta"),
            lit("ALTA").alias("criticidad_alerta"),
            concat_ws(
                " ",
                lit("Equipo sin señal GPS por"),
                col("minutos_sin_senal").cast("string"),
                lit("minutos"),
            ).alias("descripcion"),
            lit("gps_eventos").alias("source_type"),
            current_timestamp().alias("processing_ts"),
            lit(RUN_ID).alias("run_id"),
        )
    )

    df_alertas_sin_senal_gold = add_process_partition(df_alertas_sin_senal, process_date)

    sin_senal_records = write_gold(
        df=df_alertas_sin_senal_gold,
        path=GOLD_PATHS["alertas_sin_senal"],
        partition_cols=["year", "month", "day"],
    )

    alertas_records = write_gold(
        df=df_alertas_sin_senal_gold,
        path=GOLD_PATHS["alertas_operativas"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    df_indicadores_gps = (
        df_estado
        .agg(
            count("*").alias("total_equipos_con_gps"),
            spark_sum(
                when(col("estado_senal") == "SIN_SEÑAL", 1).otherwise(0)
            ).alias("total_equipos_sin_senal"),
            spark_sum(
                when(col("estado_senal") == "OK", 1).otherwise(0)
            ).alias("total_equipos_ok"),
        )
        .withColumn("source_type", lit("gps_eventos"))
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    df_indicadores_gps_gold = add_process_partition(df_indicadores_gps, process_date)

    indicadores_records = write_gold(
        df=df_indicadores_gps_gold,
        path=GOLD_PATHS["indicadores_operativos"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    return {
        "source_type": "gps_eventos",
        "status": "SUCCESS",
        "gold_outputs": [
            {"name": "estado_gps_equipos", "records": estado_records},
            {"name": "alertas_sin_senal", "records": sin_senal_records},
            {"name": "alertas_operativas", "records": alertas_records},
            {"name": "indicadores_operativos", "records": indicadores_records},
        ],
    }


# ============================================================
# Reglas Gold: Mantenimiento
# ============================================================

def process_gold_mantenimiento(process_date: str) -> dict:
    if not silver_exists("mantenimiento"):
        return {
            "source_type": "mantenimiento",
            "status": "NO_SILVER_DATA",
            "gold_outputs": [],
        }

    df_mant = spark.read.parquet(SILVER_PATHS["mantenimiento"])

    df_fallas_recurrentes = (
        df_mant
        .filter(col("criticidad") == "ALTA")
        .groupBy("equipo_id")
        .agg(count("*").alias("total_fallas_criticas"))
        .filter(col("total_fallas_criticas") > 3)
        .withColumn("flag_falla_recurrente", lit(1))
        .withColumn("nivel_alerta", lit("ALTA"))
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    df_fallas_recurrentes_gold = add_process_partition(df_fallas_recurrentes, process_date)

    fallas_records = write_gold(
        df=df_fallas_recurrentes_gold,
        path=GOLD_PATHS["fallas_recurrentes"],
        partition_cols=["year", "month", "day"],
    )

    df_alertas_mantenimiento = (
        df_mant
        .filter(col("criticidad") == "ALTA")
        .select(
            col("equipo_id"),
            col("fecha").cast("string").alias("fecha_evento"),
            lit("MANTENIMIENTO_CRITICO").alias("tipo_alerta"),
            lit("ALTA").alias("criticidad_alerta"),
            concat_ws(
                " - ",
                lit("Falla crítica registrada"),
                col("tipo_falla"),
            ).alias("descripcion"),
            lit("mantenimiento").alias("source_type"),
            current_timestamp().alias("processing_ts"),
            lit(RUN_ID).alias("run_id"),
        )
    )

    df_alertas_recurrentes = (
        df_fallas_recurrentes
        .select(
            col("equipo_id"),
            lit(process_date).alias("fecha_evento"),
            lit("FALLA_RECURRENTE").alias("tipo_alerta"),
            lit("ALTA").alias("criticidad_alerta"),
            concat_ws(
                " ",
                lit("Equipo con"),
                col("total_fallas_criticas").cast("string"),
                lit("fallas críticas acumuladas"),
            ).alias("descripcion"),
            lit("mantenimiento").alias("source_type"),
            current_timestamp().alias("processing_ts"),
            lit(RUN_ID).alias("run_id"),
        )
    )

    df_alertas_mantenimiento_gold = add_process_partition(df_alertas_mantenimiento, process_date)
    df_alertas_recurrentes_gold = add_process_partition(df_alertas_recurrentes, process_date)

    df_alertas_mantenimiento_total = (
        df_alertas_mantenimiento_gold
        .unionByName(df_alertas_recurrentes_gold, allowMissingColumns=True)
    )

    alertas_mant_records = write_gold(
        df=df_alertas_mantenimiento_total,
        path=GOLD_PATHS["alertas_operativas"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    df_indicadores_mant = (
        df_mant
        .agg(
            count("*").alias("total_mantenimientos"),
            countDistinct("equipo_id").alias("equipos_con_mantenimiento"),
            spark_sum(
                when(col("criticidad") == "ALTA", 1).otherwise(0)
            ).alias("total_fallas_criticas"),
            spark_sum(
                when(col("criticidad") == "MEDIA", 1).otherwise(0)
            ).alias("total_fallas_medias"),
            spark_sum(
                when(col("criticidad") == "BAJA", 1).otherwise(0)
            ).alias("total_fallas_bajas"),
        )
        .withColumn("total_equipos_falla_recurrente", lit(safe_count(df_fallas_recurrentes)))
        .withColumn("source_type", lit("mantenimiento"))
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    df_indicadores_mant_gold = add_process_partition(df_indicadores_mant, process_date)

    indicadores_records = write_gold(
        df=df_indicadores_mant_gold,
        path=GOLD_PATHS["indicadores_operativos"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    return {
        "source_type": "mantenimiento",
        "status": "SUCCESS",
        "gold_outputs": [
            {"name": "fallas_recurrentes", "records": fallas_records},
            {"name": "alertas_operativas_mantenimiento", "records": alertas_mant_records},
            {"name": "indicadores_operativos", "records": indicadores_records},
        ],
    }


# ============================================================
# Reglas Gold: Eventos Operativos
# ============================================================

def process_gold_eventos_operativos(process_date: str) -> dict:
    if not silver_exists("eventos_operativos"):
        return {
            "source_type": "eventos_operativos",
            "status": "NO_SILVER_DATA",
            "gold_outputs": [],
        }

    df_evt = spark.read.parquet(SILVER_PATHS["eventos_operativos"])

    df_alertas_eventos = (
        df_evt
        .filter(col("estado").isin("FALLA", "DETENIDO", "MANTENIMIENTO"))
        .select(
            col("equipo_id"),
            col("timestamp").cast("string").alias("fecha_evento"),
            lit("EVENTO_OPERATIVO_CRITICO").alias("tipo_alerta"),
            when(col("estado") == "FALLA", lit("ALTA"))
            .when(col("estado") == "DETENIDO", lit("MEDIA"))
            .otherwise(lit("MEDIA"))
            .alias("criticidad_alerta"),
            concat_ws(
                " - ",
                lit("Evento operativo"),
                col("tipo_evento"),
                col("estado"),
            ).alias("descripcion"),
            lit("eventos_operativos").alias("source_type"),
            current_timestamp().alias("processing_ts"),
            lit(RUN_ID).alias("run_id"),
        )
    )

    df_alertas_eventos_gold = add_process_partition(df_alertas_eventos, process_date)

    alertas_records = write_gold(
        df=df_alertas_eventos_gold,
        path=GOLD_PATHS["alertas_operativas"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    df_indicadores_evt = (
        df_evt
        .agg(
            count("*").alias("total_eventos_operativos"),
            countDistinct("equipo_id").alias("equipos_con_eventos"),
            spark_sum(
                when(col("estado") == "FALLA", 1).otherwise(0)
            ).alias("total_eventos_falla"),
            spark_sum(
                when(col("estado") == "DETENIDO", 1).otherwise(0)
            ).alias("total_eventos_detenidos"),
            spark_sum(
                when(col("estado") == "MANTENIMIENTO", 1).otherwise(0)
            ).alias("total_eventos_mantenimiento"),
            spark_sum(
                when(col("estado") == "OPERATIVO", 1).otherwise(0)
            ).alias("total_eventos_operativo"),
        )
        .withColumn("source_type", lit("eventos_operativos"))
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    df_indicadores_evt_gold = add_process_partition(df_indicadores_evt, process_date)

    indicadores_records = write_gold(
        df=df_indicadores_evt_gold,
        path=GOLD_PATHS["indicadores_operativos"],
        partition_cols=["year", "month", "day", "source_type"],
    )

    return {
        "source_type": "eventos_operativos",
        "status": "SUCCESS",
        "gold_outputs": [
            {"name": "alertas_operativas", "records": alertas_records},
            {"name": "indicadores_operativos", "records": indicadores_records},
        ],
    }


# ============================================================
# Tabla Gold consolidada para consulta SQL del caso
# ============================================================

def process_gold_resumen_equipos(process_date: str) -> dict:
    if not silver_exists("gps_eventos"):
        return {
            "source_type": "resumen_equipos",
            "status": "NO_GPS_SILVER_DATA",
            "records": 0,
        }

    df_estado_gps = get_latest_gps_by_equipo()

    df_estado_base = (
        df_estado_gps
        .select(
            col("equipo_id"),
            col("ultima_senal_gps"),
            col("estado_senal"),
            col("minutos_sin_senal"),
        )
    )

    if silver_exists("mantenimiento"):
        df_mant = spark.read.parquet(SILVER_PATHS["mantenimiento"])

        df_fallas = (
            df_mant
            .filter(col("criticidad") == "ALTA")
            .groupBy("equipo_id")
            .agg(count("*").alias("total_fallas_criticas"))
        )

        df_resumen = (
            df_estado_base
            .join(df_fallas, on="equipo_id", how="left")
            .fillna({"total_fallas_criticas": 0})
        )
    else:
        df_resumen = df_estado_base.withColumn("total_fallas_criticas", lit(0))

    df_resumen = (
        df_resumen
        .withColumn(
            "flag_falla_recurrente",
            when(col("total_fallas_criticas") > 3, lit(1)).otherwise(lit(0))
        )
        .withColumn(
            "estado",
            when(col("estado_senal") == "SIN_SEÑAL", lit("SIN_SEÑAL"))
            .otherwise(lit("OK"))
        )
        .withColumn("processing_ts", current_timestamp())
        .withColumn("run_id", lit(RUN_ID))
    )

    df_resumen_gold = add_process_partition(df_resumen, process_date)

    records = write_gold(
        df=df_resumen_gold,
        path=GOLD_PATHS["resumen_equipos"],
        partition_cols=["year", "month", "day"],
    )

    return {
        "source_type": "resumen_equipos",
        "status": "SUCCESS",
        "records": records,
    }


# ============================================================
# SNS - Notificaciones de alertas
# ============================================================

def publish_sns_alert(process_date: str, processed_summary: list[dict]):
    if not SNS_TOPIC_ARN:
        print("SNS_TOPIC_ARN no configurado. No se enviará correo de alertas.")
        return

    total_alertas = 0
    lines = []

    for source in processed_summary:
        source_type = source.get("source_type", "desconocido")
        outputs = source.get("gold_outputs", [])

        for output in outputs:
            name = output.get("name", "")
            records = int(output.get("records", 0))

            if "alertas" in name and records > 0:
                total_alertas += records
                lines.append(
                    f"- Fuente: {source_type} | Salida: {name} | Alertas: {records}"
                )

    if total_alertas == 0:
        print("No hay alertas para notificar por SNS.")
        return

    subject = f"[MINING OPS] Alertas operativas generadas - {process_date}"

    message = (
        "Se generaron alertas operativas en la capa Gold.\n\n"
        f"run_id: {RUN_ID}\n"
        f"execution_mode: {EXECUTION_MODE}\n"
        f"process_date: {process_date}\n"
        f"total_alertas: {total_alertas}\n\n"
        "Detalle:\n"
        + "\n".join(lines)
        + "\n\nTablas Athena sugeridas:\n"
        "- tc_de_mining_ops.gold_alertas_operativas\n"
        "- tc_de_mining_ops.gold_alertas_sin_senal\n"
        "\n\nUbicación Gold:\n"
        f"s3://{DATALAKE_BUCKET}/gold/\n"
    )

    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=subject,
        Message=message,
    )

    print(f"Correo SNS enviado. Total alertas: {total_alertas}")


# ============================================================
# Auditoría del Job
# ============================================================

def write_control(process_date: str, processed_summary: list[dict]):
    control = {
        "run_id": RUN_ID,
        "job_name": "tc-de-mining-ops-silver-gold",
        "execution_mode": EXECUTION_MODE,
        "process_date": process_date,
        "status": "SUCCESS",
        "sns_topic_arn": SNS_TOPIC_ARN,
        "processed_sources": processed_summary,
        "processed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    control_key = f"audit/control/silver_gold/run_id={RUN_ID}/control.json"

    put_json_s3(
        bucket=DATALAKE_BUCKET,
        key=control_key,
        payload=control,
    )


# ============================================================
# Main
# ============================================================

def main():
    print("=" * 90)
    print("Inicio Silver -> Gold")
    print(f"datalake_bucket : {DATALAKE_BUCKET}")
    print(f"run_id          : {RUN_ID}")
    print(f"execution_mode  : {EXECUTION_MODE}")
    print(f"sns_topic_arn   : {SNS_TOPIC_ARN or 'no configurado'}")
    print("=" * 90)

    bronze_silver_control = read_bronze_silver_control()
    process_date = get_process_date_from_controls(bronze_silver_control)
    sources_to_process = build_execution_sources(bronze_silver_control)

    print("=" * 90)
    print(f"process_date       : {process_date}")
    print(f"sources_to_process : {sources_to_process}")
    print("=" * 90)

    processed_summary = []

    for source_type in sources_to_process:
        if source_type == "gps_eventos":
            processed_summary.append(process_gold_gps(process_date))

        elif source_type == "mantenimiento":
            processed_summary.append(process_gold_mantenimiento(process_date))

        elif source_type == "eventos_operativos":
            processed_summary.append(process_gold_eventos_operativos(process_date))

        else:
            print(f"Fuente no soportada en Gold: {source_type}")

    # Esta tabla consolida la lógica solicitada en el SQL del caso:
    # fallas críticas + última señal GPS + estado OK/SIN_SEÑAL.
    if silver_exists("gps_eventos"):
        processed_summary.append(process_gold_resumen_equipos(process_date))

    # Envía correo si se generaron alertas.
    publish_sns_alert(process_date, processed_summary)

    # Guarda control final.
    write_control(process_date, processed_summary)

    print("Silver -> Gold finalizado correctamente")
    spark.stop()


if __name__ == "__main__":
    main()