SELECT
    equipo_id,
    total_fallas_criticas,
    ultima_senal_gps,
    estado
FROM tc_de_mining_ops.gold_resumen_equipos
WHERE total_fallas_criticas > 3
   OR estado = 'SIN_SEÑAL'
ORDER BY total_fallas_criticas DESC, ultima_senal_gps DESC;
