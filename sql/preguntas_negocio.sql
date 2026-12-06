-- Preguntas de negocio respondidas con una consulta sencilla sobre la capa BI.
-- Se ejecutan en el notebook 05 (reemplazando ${catalogo}) o en el SQL Editor de Databricks.
-- Convenciones: tasas en %, variaciones de tasas en puntos porcentuales (pp), «†» = referencial (CV > 15 %).

-- P1. ¿Qué departamentos tienen la mayor y la menor tasa de empleo informal en 2025,
--     y cuáles subieron o bajaron en el ranking frente a 2024?
SELECT puesto, departamento, ROUND(tasa_informalidad, 1) AS tasa_informalidad_pct, marca,
       ROUND(variacion_anual_pp, 1) AS variacion_pp, cambio_puesto
FROM ${catalogo}.bi.vw_ranking_informalidad
WHERE anio = 2025
ORDER BY puesto;

-- P2. ¿Dónde es mayor la brecha de género en la tasa de actividad (mujeres − hombres) en 2025?
SELECT departamento, ROUND(tasa_hombres, 1) AS hombres_pct, ROUND(tasa_mujeres, 1) AS mujeres_pct,
       ROUND(brecha_pp, 1) AS brecha_pp, brecha_significativa_aprox
FROM ${catalogo}.bi.vw_brecha_genero
WHERE anio = 2025 AND indicador_id = 'TASA_ACTIVIDAD' AND departamento_id <> 'PE'
ORDER BY brecha_pp ASC
LIMIT 10;

-- P3. ¿Cómo cambió entre 2024 y 2025 cada indicador a nivel nacional?
SELECT indicador, anio, ROUND(valor, 2) AS valor, ROUND(variacion_anual, 2) AS variacion, unidad_variacion,
       ROUND(cv, 2) AS cv_pct
FROM ${catalogo}.bi.vw_empleo_departamental
WHERE departamento_id = 'PE' AND desagregacion_id = 'total'
ORDER BY indicador_orden, anio;

-- P4. ¿Los departamentos con más informalidad tienen menos afiliados al SPP por ocupado? (asociación, no causalidad)
SELECT departamento, ROUND(tasa_informalidad, 1) AS tasa_informalidad_pct,
       ROUND(afiliados_spp_por_100_ocupados, 1) AS afiliados_spp_x100_ocupados,
       ROUND(credito_por_ocupado_soles) AS credito_por_ocupado_soles
FROM ${catalogo}.bi.vw_contexto_departamental
WHERE anio = 2025 AND departamento_id <> 'PE'
ORDER BY tasa_informalidad DESC;

-- P4b. Correlación de Pearson entre informalidad y afiliación previsional (24 departamentos).
SELECT anio, ROUND(CORR(tasa_informalidad, afiliados_spp_por_100_ocupados), 3) AS correlacion_informalidad_spp,
       ROUND(CORR(tasa_informalidad, credito_por_ocupado_soles), 3) AS correlacion_informalidad_credito
FROM ${catalogo}.bi.vw_contexto_departamental
WHERE departamento_id <> 'PE'
GROUP BY anio ORDER BY anio;

-- P5. ¿En qué rama de actividad es mayor la informalidad en cada departamento (2025)?
SELECT departamento, categoria AS rama, ROUND(valor, 1) AS tasa_informalidad_pct, marca
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY departamento_id ORDER BY valor DESC) AS r
  FROM ${catalogo}.bi.vw_empleo_departamental
  WHERE anio = 2025 AND indicador_id = 'TASA_INFORMALIDAD' AND desagregacion_id = 'rama' AND publicable
    AND es_unidad_mapa
) WHERE r = 1
ORDER BY tasa_informalidad_pct DESC;
