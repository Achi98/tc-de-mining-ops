-- Validar resumen de equipos
SELECT *
FROM tc_de_mining_ops.gold_resumen_equipos
LIMIT 10;

-- Validar alertas por tipo y fuente
SELECT
    source_type,
    tipo_alerta,
    criticidad_alerta,
    COUNT(*) AS total_alertas
FROM tc_de_mining_ops.gold_alertas_operativas
GROUP BY source_type, tipo_alerta, criticidad_alerta
ORDER BY total_alertas DESC;

-- Validar estado operativo Hot
SELECT *
FROM tc_de_mining_ops.vw_hot_gps_estado_operativo
ORDER BY minutos_sin_senal DESC;

-- Validar indicadores operativos
SELECT *
FROM tc_de_mining_ops.gold_indicadores_operativos;
