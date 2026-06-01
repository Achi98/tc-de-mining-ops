import json
import os
import re
import uuid
import boto3
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, Any, Tuple, List, Optional

s3 = boto3.client("s3")

DATALAKE_BUCKET = os.environ.get("DATALAKE_BUCKET", "tc-de-mining-ops-datalake")

BRONZE_PREFIX = os.environ.get("BRONZE_PREFIX", "bronze/gps_eventos")
HOT_PREFIX = os.environ.get("HOT_PREFIX", "hot/gps_estado_actual")
REJECTED_PREFIX = os.environ.get("REJECTED_PREFIX", "rejected/gps_eventos")

LAMBDA_NAME = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "tc-de-mining-ops-gps-ingestion")

REQUIRED_FIELDS = [
    "equipo_id",
    "timestamp",
    "latitud",
    "longitud",
    "velocidad",
    "estado"
]

VALID_ESTADOS = {
    "OPERATIVO",
    "DETENIDO",
    "MANTENIMIENTO",
    "FALLA",
    "SIN_SEÑAL"
}


# ============================================================
# Utilidades generales
# ============================================================

def now_utc_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_timestamp(value: str) -> datetime:
    accepted_formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%SZ"
    ]

    value = str(value).strip()

    for fmt in accepted_formats:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue

    raise ValueError(f"timestamp inválido: {value}")


def normalize_equipo_id(value: Any) -> str:
    return str(value).strip().upper()


def normalize_estado(value: Any) -> str:
    return str(value).strip().upper()


def sanitize_for_s3_key(value: str) -> str:
    value = str(value).strip().upper()
    return re.sub(r"[^A-Z0-9_\-]", "_", value)


# ============================================================
# Validación
# ============================================================

def validate_event(event: Dict[str, Any]) -> Tuple[bool, List[str]]:
    errors = []

    for field in REQUIRED_FIELDS:
        if field not in event or event[field] in [None, ""]:
            errors.append(f"campo obligatorio vacío o ausente: {field}")

    if errors:
        return False, errors

    try:
        parse_timestamp(event["timestamp"])
    except Exception as exc:
        errors.append(str(exc))

    try:
        latitud = float(event["latitud"])
        if latitud < -90 or latitud > 90:
            errors.append("latitud fuera de rango")
    except Exception:
        errors.append("latitud no numérica")

    try:
        longitud = float(event["longitud"])
        if longitud < -180 or longitud > 180:
            errors.append("longitud fuera de rango")
    except Exception:
        errors.append("longitud no numérica")

    try:
        velocidad = float(event["velocidad"])
        if velocidad < 0:
            errors.append("velocidad negativa")
    except Exception:
        errors.append("velocidad no numérica")

    estado = normalize_estado(event["estado"])
    if estado not in VALID_ESTADOS:
        errors.append(f"estado inválido: {estado}")

    return len(errors) == 0, errors


def build_normalized_event(event: Dict[str, Any]) -> Dict[str, Any]:
    event_ts = parse_timestamp(event["timestamp"])

    return {
        "equipo_id": normalize_equipo_id(event["equipo_id"]),
        "timestamp": event_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "latitud": float(event["latitud"]),
        "longitud": float(event["longitud"]),
        "velocidad": float(event["velocidad"]),
        "estado": normalize_estado(event["estado"]),
        "ingestion_ts_utc": now_utc_str()
    }


# ============================================================
# S3 helpers
# ============================================================

def put_json_s3(bucket: str, key: str, data: Dict[str, Any]) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json"
    )


def put_jsonl_s3(bucket: str, key: str, records: List[Dict[str, Any]]) -> None:
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in records)

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson"
    )


def get_json_s3(bucket: str, key: str) -> Optional[Dict[str, Any]]:
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        body = response["Body"].read().decode("utf-8")
        return json.loads(body)
    except s3.exceptions.NoSuchKey:
        return None
    except Exception:
        return None


# ============================================================
# HOT: estado actual curado por equipo
# ============================================================

def build_hot_key(equipo_id: str) -> str:
    safe_equipo_id = sanitize_for_s3_key(equipo_id)
    return f"{HOT_PREFIX}/estado_actual_{safe_equipo_id}.json"


def get_existing_hot_state(equipo_id: str) -> Optional[Dict[str, Any]]:
    key = build_hot_key(equipo_id)
    return get_json_s3(DATALAKE_BUCKET, key)


def update_hot_state(normalized_event: Dict[str, Any]) -> None:
    equipo_id = normalized_event["equipo_id"]
    event_ts = parse_timestamp(normalized_event["timestamp"])

    existing_state = get_existing_hot_state(equipo_id)

    if existing_state:
        existing_ts_raw = existing_state.get("ultima_senal_gps")

        if existing_ts_raw:
            existing_ts = parse_timestamp(existing_ts_raw)

            # Evita que un evento antiguo reemplace el último estado conocido.
            if event_ts < existing_ts:
                print(f"Evento antiguo omitido en Hot | equipo_id={equipo_id}")
                return

    hot_state = {
        "equipo_id": equipo_id,
        "ultima_senal_gps": normalized_event["timestamp"],
        "latitud": normalized_event["latitud"],
        "longitud": normalized_event["longitud"],
        "velocidad": normalized_event["velocidad"],
        "estado_operativo": normalized_event["estado"],
        "ingestion_ts_utc": normalized_event["ingestion_ts_utc"],
        "fecha_actualizacion_utc": now_utc_str(),
        "source": "sqs",
        "lambda_name": LAMBDA_NAME
    }

    key = build_hot_key(equipo_id)
    put_json_s3(DATALAKE_BUCKET, key, hot_state)

    print(f"Hot actualizado: s3://{DATALAKE_BUCKET}/{key}")


# ============================================================
# Bronze / Rejected
# ============================================================

def build_bronze_key(event_ts: datetime) -> str:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    file_id = str(uuid.uuid4())

    return (
        f"{BRONZE_PREFIX}/"
        f"year={event_ts.year}/"
        f"month={event_ts.month:02d}/"
        f"day={event_ts.day:02d}/"
        f"hour={event_ts.hour:02d}/"
        f"gps_events_{run_id}_{file_id}.jsonl"
    )


def build_rejected_key() -> str:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    file_id = str(uuid.uuid4())

    return f"{REJECTED_PREFIX}/gps_rejected_{run_id}_{file_id}.jsonl"


def build_bronze_record(raw_event: Dict[str, Any]) -> Dict[str, Any]:
    bronze_record = dict(raw_event)

    bronze_record["_ingestion_metadata"] = {
        "ingestion_ts_utc": now_utc_str(),
        "source": "sqs",
        "lambda_name": LAMBDA_NAME
    }

    return bronze_record


# ============================================================
# Lambda handler
# ============================================================

def lambda_handler(event, context):
    valid_bronze_records_by_hour = defaultdict(list)
    rejected_records = []
    batch_item_failures = []

    records = event.get("Records", [])

    for record in records:
        message_id = record.get("messageId")

        try:
            raw_event = json.loads(record["body"])

            is_valid, errors = validate_event(raw_event)

            if not is_valid:
                rejected_records.append({
                    "raw_record": raw_event,
                    "validation_errors": errors,
                    "rejected_at_utc": now_utc_str(),
                    "source": "sqs",
                    "lambda_name": LAMBDA_NAME
                })
                continue

            normalized_event = build_normalized_event(raw_event)
            event_ts = parse_timestamp(normalized_event["timestamp"])

            # 1. Actualiza Hot: último estado curado por equipo.
            update_hot_state(normalized_event)

            # 2. Guarda Bronze: evento original + metadata.
            bronze_record = build_bronze_record(raw_event)

            hour_key = event_ts.strftime("%Y-%m-%d-%H")
            valid_bronze_records_by_hour[hour_key].append((event_ts, bronze_record))

        except Exception as exc:
            print(f"Error técnico procesando mensaje {message_id}: {str(exc)}")

            if message_id:
                batch_item_failures.append({
                    "itemIdentifier": message_id
                })

    total_validos = 0

    for _, grouped_records in valid_bronze_records_by_hour.items():
        if not grouped_records:
            continue

        first_ts = grouped_records[0][0]
        records_to_write = [item[1] for item in grouped_records]

        bronze_key = build_bronze_key(first_ts)

        put_jsonl_s3(
            bucket=DATALAKE_BUCKET,
            key=bronze_key,
            records=records_to_write
        )

        total_validos += len(records_to_write)

        print(f"Registros válidos guardados en s3://{DATALAKE_BUCKET}/{bronze_key}")

    if rejected_records:
        rejected_key = build_rejected_key()

        put_jsonl_s3(
            bucket=DATALAKE_BUCKET,
            key=rejected_key,
            records=rejected_records
        )

        print(f"Registros rechazados guardados en s3://{DATALAKE_BUCKET}/{rejected_key}")

    summary = {
        "total_recibidos": len(records),
        "total_validos": total_validos,
        "total_rechazados": len(rejected_records),
        "total_fallidos_tecnicos": len(batch_item_failures),
        "hot_prefix": HOT_PREFIX,
        "bronze_prefix": BRONZE_PREFIX,
        "rejected_prefix": REJECTED_PREFIX
    }

    print(json.dumps(summary, ensure_ascii=False))

    return {
        "batchItemFailures": batch_item_failures
    }