# TC DE Mining Ops - AWS Data Engineering Case

Solución Data Engineering en AWS para monitoreo de equipos operativos con GPS near real time, procesamiento batch de mantenimiento/eventos, validaciones de calidad, Data Lake medallion, alertas y consultas Athena.

## Arquitectura

- SQS
- Lambda
- S3 Data Lake
- AWS Glue / PySpark
- Athena
- SNS
- CloudWatch

## Pipelines

1. GPS near real time: SQS → Lambda → Hot + Bronze.
2. Batch mantenimiento/eventos: Landing → Bronze → Silver → Gold.
3. GPS histórico: EventBridge → Lambda → Glue Bronze-Silver → Glue Silver-Gold.

## Capas S3

- landing/
- bronze/
- silver/
- gold/
- hot/
- rejected/
- audit/

## Consultas

Los scripts SQL de Athena se ubican en `athena/`.
