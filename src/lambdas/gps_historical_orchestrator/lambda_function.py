#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import os
import time
from datetime import datetime, timezone

import boto3

glue = boto3.client("glue")

DATALAKE_BUCKET = os.environ["DATALAKE_BUCKET"]
JOB_BRONZE_SILVER = os.environ["JOB_BRONZE_SILVER"]
JOB_SILVER_GOLD = os.environ.get("JOB_SILVER_GOLD")

RUN_SILVER_GOLD = os.environ.get("RUN_SILVER_GOLD", "false").lower() == "true"

POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "20"))
MAX_WAIT_SECONDS = int(os.environ.get("MAX_WAIT_SECONDS", "600"))


def start_glue_job(job_name: str, arguments: dict) -> str:
    response = glue.start_job_run(
        JobName=job_name,
        Arguments=arguments,
    )

    return response["JobRunId"]


def wait_glue_job(job_name: str, job_run_id: str) -> None:
    start_time = time.time()

    while True:
        response = glue.get_job_run(
            JobName=job_name,
            RunId=job_run_id,
            PredecessorsIncluded=False,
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


def lambda_handler(event, context):
    print("Evento recibido:")
    print(json.dumps(event, indent=2))

    run_id = "gps-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    print("=" * 90)
    print("GPS Historical Orchestrator")
    print(f"datalake_bucket : {DATALAKE_BUCKET}")
    print(f"run_id          : {run_id}")
    print(f"execution_mode  : gps")
    print("=" * 90)

    bronze_silver_args = {
        "--datalake_bucket": DATALAKE_BUCKET,
        "--run_id": run_id,
        "--execution_mode": "gps",
    }

    bronze_silver_run_id = start_glue_job(
        job_name=JOB_BRONZE_SILVER,
        arguments=bronze_silver_args,
    )

    wait_glue_job(
        job_name=JOB_BRONZE_SILVER,
        job_run_id=bronze_silver_run_id,
    )

    result = {
        "run_id": run_id,
        "execution_mode": "gps",
        "bronze_silver_run_id": bronze_silver_run_id,
    }

    if RUN_SILVER_GOLD:
        if not JOB_SILVER_GOLD:
            raise ValueError("RUN_SILVER_GOLD=true pero JOB_SILVER_GOLD no está configurado.")

        silver_gold_args = {
            "--datalake_bucket": DATALAKE_BUCKET,
            "--run_id": run_id,
            "--execution_mode": "gps",
        }

        silver_gold_run_id = start_glue_job(
            job_name=JOB_SILVER_GOLD,
            arguments=silver_gold_args,
        )

        wait_glue_job(
            job_name=JOB_SILVER_GOLD,
            job_run_id=silver_gold_run_id,
        )

        result["silver_gold_run_id"] = silver_gold_run_id

    print("Pipeline GPS histórico finalizado correctamente")

    return {
        "statusCode": 200,
        "body": json.dumps(result, ensure_ascii=False),
    }