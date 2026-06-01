#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Glue Job: tc-de-mining-ops-landing-bronze

Capa:
Landing -> Bronze

Parámetros runtime permitidos:
--datalake_bucket
--run_id

No recibe como parámetro:
--source_bucket
--source_key
--source_type
--process_date
--bronze_path

Estos datos se leen desde:
s3://<datalake_bucket>/audit/orchestration/inbound/run_id=<run_id>/event.json
"""

import json
import os
import sys
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")


def get_arg(name: str, required: bool = False, default=None):
    key = f"--{name}"

    if key in sys.argv:
        return sys.argv[sys.argv.index(key) + 1]

    if required:
        raise ValueError(f"Falta argumento requerido: {key}")

    return default


def read_json(bucket: str, key: str) -> dict:
    response = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(response["Body"].read().decode("utf-8"))


def put_json(bucket: str, key: str, payload: dict) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def main():
    datalake_bucket = get_arg("datalake_bucket", required=True)
    run_id = get_arg("run_id", required=True)

    inbound_control_key = f"audit/orchestration/inbound/run_id={run_id}/event.json"
    inbound_control = read_json(datalake_bucket, inbound_control_key)

    source_bucket = inbound_control["source_bucket"]
    source_key = inbound_control["source_key"]
    source_type = inbound_control["source_type"]
    process_date = inbound_control["process_date"]

    now_utc = datetime.now(timezone.utc)
    file_name = os.path.basename(source_key)

    bronze_key = (
        f"bronze/{source_type}/"
        f"ingestion_year={now_utc.year}/"
        f"ingestion_month={now_utc.month:02d}/"
        f"ingestion_day={now_utc.day:02d}/"
        f"run_id={run_id}/"
        f"{file_name}"
    )

    print("=" * 90)
    print("Landing -> Bronze")
    print(f"run_id          : {run_id}")
    print(f"source_bucket   : {source_bucket}")
    print(f"source_key      : {source_key}")
    print(f"source_type     : {source_type}")
    print(f"process_date    : {process_date}")
    print(f"datalake_bucket : {datalake_bucket}")
    print(f"bronze_key      : {bronze_key}")
    print("=" * 90)

    s3.copy_object(
        Bucket=datalake_bucket,
        CopySource={
            "Bucket": source_bucket,
            "Key": source_key,
        },
        Key=bronze_key,
        MetadataDirective="COPY",
    )

    output_control = {
        "run_id": run_id,
        "job_name": "tc-de-mining-ops-landing-bronze",
        "source_type": source_type,
        "process_date": process_date,
        "landing_bucket": source_bucket,
        "landing_key": source_key,
        "landing_path": f"s3://{source_bucket}/{source_key}",
        "datalake_bucket": datalake_bucket,
        "bronze_key": bronze_key,
        "bronze_path": f"s3://{datalake_bucket}/{bronze_key}",
        "status": "SUCCESS",
        "processed_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    output_control_key = f"audit/control/landing_bronze/run_id={run_id}/control.json"

    put_json(
        bucket=datalake_bucket,
        key=output_control_key,
        payload=output_control,
    )

    print("Landing -> Bronze finalizado correctamente")
    print(f"Control generado: s3://{datalake_bucket}/{output_control_key}")


if __name__ == "__main__":
    main()