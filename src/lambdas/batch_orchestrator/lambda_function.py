#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import os
import re
import time
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")
glue = boto3.client("glue")

DATALAKE_BUCKET = os.environ["DATALAKE_BUCKET"]
JOB_LANDING_BRONZE = os.environ["JOB_LANDING_BRONZE"]
JOB_BRONZE_SILVER = os.environ["JOB_BRONZE_SILVER"]
JOB_SILVER_GOLD = os.environ["JOB_SILVER_GOLD"]

POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "20"))
MAX_WAIT_SECONDS = int(os.environ.get("MAX_WAIT_SECONDS", "600"))


def infer_source_type(source_key: str) -> str:
    key = source_key.lower()

    if key.startswith("mantenimiento/"):
        return "mantenimiento"

    if key.startswith("eventos_operativos/"):
        return "eventos_operativos"

    raise ValueError(f"Ruta no soportada: {source_key}")


def infer_process_date(source_key: str) -> str:
    """
    Obtiene la última fecha YYYY-MM-DD encontrada en el nombre del archivo.
    Ejemplo:
    mantenimiento_2026-04-01_2026-06-01.csv -> 2026-06-01
    """
    matches = re.findall(r"\d{4}-\d{2}-\d{2}", source_key)

    if matches:
        return matches[-1]

    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def put_json(bucket: str, key: str, payload: dict) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def start_glue_job(job_name: str, run_id: str) -> str:
    response = glue.start_job_run(
        JobName=job_name,
        Arguments={
            "--datalake_bucket": DATALAKE_BUCKET,
            "--run_id": run_id
        },
    )

    return response["JobRunId"]


def wait_glue_job(job_name: str, job_run_id: str) -> None:
    start_time = time.time()

    while True:
        response = glue.get_job_run(
            JobName=job_name,
            RunId=job_run_id,
            PredecessorsIncluded=False
        )

        state = response["JobRun"]["JobRunState"]
        print(f"Job={job_name} | RunId={job_run_id} | State={state}")

        if state == "SUCCEEDED":
            return

        if state in ["FAILED", "ERROR", "STOPPED", "TIMEOUT"]:
            raise RuntimeError(
                f"Glue Job falló: {job_name} | RunId={job_run_id} | State={state}"
            )

        if time.time() - start_time > MAX_WAIT_SECONDS:
            raise TimeoutError(
                f"Timeout esperando Glue Job: {job_name} | RunId={job_run_id}"
            )

        time.sleep(POLL_SECONDS)


def process_s3_file(source_bucket: str, source_key: str) -> dict:
    source_type = infer_source_type(source_key)
    process_date = infer_process_date(source_key)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    inbound_control = {
        "run_id": run_id,
        "source_bucket": source_bucket,
        "source_key": source_key,
        "source_type": source_type,
        "process_date": process_date,
        "landing_path": f"s3://{source_bucket}/{source_key}",
        "created_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "status": "RECEIVED"
    }

    inbound_control_key = f"audit/orchestration/inbound/run_id={run_id}/event.json"

    put_json(
        bucket=DATALAKE_BUCKET,
        key=inbound_control_key,
        payload=inbound_control
    )

    print("=" * 90)
    print("Batch Orchestrator")
    print(f"source_bucket       : {source_bucket}")
    print(f"source_key          : {source_key}")
    print(f"source_type         : {source_type}")
    print(f"process_date        : {process_date}")
    print(f"run_id              : {run_id}")
    print(f"inbound_control_key : {inbound_control_key}")
    print("=" * 90)

    job_1_run_id = start_glue_job(JOB_LANDING_BRONZE, run_id)
    wait_glue_job(JOB_LANDING_BRONZE, job_1_run_id)

    job_2_run_id = start_glue_job(JOB_BRONZE_SILVER, run_id)
    wait_glue_job(JOB_BRONZE_SILVER, job_2_run_id)

    job_3_run_id = start_glue_job(JOB_SILVER_GOLD, run_id)
    wait_glue_job(JOB_SILVER_GOLD, job_3_run_id)

    return {
        "run_id": run_id,
        "source_bucket": source_bucket,
        "source_key": source_key,
        "source_type": source_type,
        "process_date": process_date,
        "job_runs": {
            "landing_bronze": job_1_run_id,
            "bronze_silver": job_2_run_id,
            "silver_gold": job_3_run_id
        }
    }


def lambda_handler(event, context):
    print("Evento recibido:")
    print(json.dumps(event, indent=2))

    results = []

    for record in event.get("Records", []):
        if record.get("eventSource") != "aws:s3":
            continue

        source_bucket = record["s3"]["bucket"]["name"]
        source_key = unquote_plus(record["s3"]["object"]["key"])

        if not source_key.lower().endswith(".csv"):
            print(f"Archivo omitido porque no es CSV: {source_key}")
            continue

        if not (
            source_key.startswith("mantenimiento/")
            or source_key.startswith("eventos_operativos/")
        ):
            print(f"Archivo omitido por ruta no soportada: {source_key}")
            continue

        result = process_s3_file(
            source_bucket=source_bucket,
            source_key=source_key
        )

        results.append(result)

    return {
        "statusCode": 200,
        "body": json.dumps(results, ensure_ascii=False)
    }