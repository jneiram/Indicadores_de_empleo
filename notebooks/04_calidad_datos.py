# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Calidad de datos: la suite que decide si se publica
# MAGIC
# MAGIC Equivalente a los tests de dbt (`unique`, `not_null`, `accepted_values`, `relationships`) más pruebas propias del dominio:
# MAGIC rangos, identidades contables (actividad + inactividad = 100), consistencia entre niveles geográficos, frescura y
# MAGIC volumen de las fuentes externas y **contraste contra una referencia independiente** (`config/referencia_control_2025.csv`,
# MAGIC calculada con DuckDB directamente sobre el CSV del INEI, fuera de Spark).
# MAGIC
# MAGIC - Severidad **error**: si falla, el notebook lanza una excepción, el Job se detiene y **no se publica la capa BI**.
# MAGIC - Severidad **aviso**: se registra y se revisa, pero no detiene.
# MAGIC - Todo resultado queda en `control.bitacora_calidad` (una fila por test y ejecución).

# COMMAND ----------

import sys
from pathlib import Path

import pandas as pd

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from indicadores_empleo import calidad as q  # noqa: E402
from indicadores_empleo.entorno import Contexto  # noqa: E402

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821
print(ctx.resumen())

S = lambda t: ctx.t("silver", t)  # noqa: E731
G = lambda t: ctx.t("gold", t)  # noqa: E731
ANIOS = ", ".join(str(a) for a in ctx.anios)
PUBLICADOS = [d["id_geo"] for d in ctx.config["geografia"]["dominios"] if d["publicado"] and d["nivel"] == "departamento"]
resultados = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Silver · EPEN personas

# COMMAND ----------

PERS = S("epen_personas")
resultados += [
    q.unique(spark, PERS, ["anio", "mes", "llave_panel"]),
    q.not_null(spark, PERS, ["factor", "estrato", "upm", "geo_publicado", "sexo", "grupo_edad", "nivel_educativo", "area"]),
    q.accepted_values(spark, PERS, "geo_publicado", PUBLICADOS),
    q.accepted_values(spark, PERS, "ocup300", [1, 2, 3, 4]),
    q.rango(spark, PERS, "factor", 0.0001, 100000),
    q.rango(spark, PERS, "edad", 14, 120),
    q.expresion(spark, "cada año del alcance tiene al menos 200 000 personas del universo", PERS,
                f"""SELECT COUNT(*) FROM (SELECT explode(array({ANIOS})) AS anio) a
                    LEFT JOIN (SELECT anio, COUNT(*) AS n FROM {PERS} GROUP BY anio) p USING (anio)
                    WHERE COALESCE(p.n, 0) < 200000"""),
    q.expresion(spark, "cuarentena EPEN <= 0,5 % del universo por año", S("epen_cuarentena"),
                f"""SELECT COUNT(*) FROM (
                      SELECT p.anio, p.n, COALESCE(c.n, 0) AS nc FROM
                        (SELECT anio, COUNT(*) AS n FROM {PERS} GROUP BY anio) p
                        LEFT JOIN (SELECT anio, COUNT(*) AS n FROM {S('epen_cuarentena')} GROUP BY anio) c USING (anio))
                    WHERE nc / (n + nc) > 0.005"""),
    q.expresion(spark, "ocupados con recodificación laboral completa (categoría, tamaño, rama)", PERS,
                f"""SELECT COUNT(*) FROM {PERS} WHERE es_ocupado = 1
                    AND (categoria_ocupacion IS NULL OR tamano_empresa IS NULL OR rama IS NULL)""",
                severidad="aviso", detalle="las celdas sin dato quedan fuera de esa desagregación, no del total"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gold · hecho principal y dimensiones

# COMMAND ----------

FCT = G("fct_empleo_departamental")
n_dominios = len([d for d in ctx.config["geografia"]["dominios"]])
n_indicadores = len(ctx.config["indicadores"]["indicadores"])
resultados += [
    q.unique(spark, FCT, ["anio", "id_geo", "id_indicador", "clave_categoria"]),
    q.not_null(spark, FCT, ["anio", "id_geo", "id_indicador", "clave_categoria", "valor", "n_muestra", "confiabilidad"]),
    q.relationships(spark, FCT, "id_geo", G("dim_geografia"), "id_geo"),
    q.relationships(spark, FCT, "id_indicador", G("dim_indicador"), "id_indicador"),
    q.relationships(spark, FCT, "clave_categoria", G("dim_categoria"), "clave_categoria"),
    q.relationships(spark, FCT, "anio", G("dim_anio"), "anio"),
    q.accepted_values(spark, FCT, "confiabilidad", ["confiable", "referencial", "suprimido"]),
    q.rango(spark, FCT, "valor", 0, 100, filtro="id_indicador LIKE 'TASA_%'"),
    q.rango(spark, FCT, "cv", 0, 200, filtro="cv IS NOT NULL"),
    q.expresion(spark, "tasa de actividad + tasa de inactividad = 100", FCT,
                f"""SELECT COUNT(*) FROM (
                      SELECT anio, id_geo, clave_categoria,
                             SUM(CASE WHEN id_indicador = 'TASA_ACTIVIDAD' THEN valor END) AS a,
                             SUM(CASE WHEN id_indicador = 'TASA_INACTIVIDAD' THEN valor END) AS i
                      FROM {FCT} GROUP BY anio, id_geo, clave_categoria)
                    WHERE ABS(a + i - 100) > 1e-6"""),
    q.expresion(spark, "PEA <= PET en cada celda", FCT,
                f"""SELECT COUNT(*) FROM {FCT} pea JOIN {FCT} pet
                      ON pea.anio = pet.anio AND pea.id_geo = pet.id_geo AND pea.clave_categoria = pet.clave_categoria
                    WHERE pea.id_indicador = 'PEA' AND pet.id_indicador = 'PET' AND pea.valor > pet.valor"""),
    q.expresion(spark, "PET nacional = suma de los 25 dominios publicados", FCT,
                f"""SELECT COUNT(*) FROM (
                      SELECT anio, SUM(CASE WHEN id_geo = 'PE' THEN valor END) AS nacional,
                             SUM(CASE WHEN id_geo NOT IN ('PE', '15') THEN valor END) AS suma_dominios
                      FROM {FCT} WHERE id_indicador = 'PET' AND clave_categoria = 'total|0' GROUP BY anio)
                    WHERE ABS(nacional - suma_dominios) / nacional > 1e-9"""),
    q.expresion(spark, "Lima con Callao (15) = Lima Metropolitana (15_1) + Lima región (15_2)", FCT,
                f"""SELECT COUNT(*) FROM (
                      SELECT anio, id_indicador, clave_categoria,
                             SUM(CASE WHEN id_geo = '15' THEN numerador END) AS lima,
                             SUM(CASE WHEN id_geo IN ('15_1', '15_2') THEN numerador END) AS partes
                      FROM {FCT} WHERE id_geo IN ('15', '15_1', '15_2') GROUP BY anio, id_indicador, clave_categoria)
                    WHERE ABS(lima - partes) > 1e-6 * lima"""),
    q.expresion(spark, "cobertura: cada año × dominio × indicador tiene su fila total", FCT,
                f"""SELECT {len(ctx.anios) * n_dominios * n_indicadores} - COUNT(*) FROM {FCT}
                    WHERE clave_categoria = 'total|0'"""),
    q.expresion(spark, "regla de publicación aplicada (n < 30 o CV > 30 ⇔ suprimido)", FCT,
                f"""SELECT COUNT(*) FROM {FCT}
                    WHERE (n_muestra < 30 OR cv > 30 OR cv IS NULL) <> (confiabilidad = 'suprimido')"""),
    q.expresion(spark, "los 24 departamentos del mapa tienen puesto en la tasa de informalidad total", FCT,
                f"""SELECT COUNT(*) FROM {FCT} WHERE id_indicador = 'TASA_INFORMALIDAD' AND clave_categoria = 'total|0'
                    AND es_unidad_mapa AND puesto IS NULL"""),
    q.expresion(spark, "totales de nivel publicables (Nacional y departamentos)", FCT,
                f"""SELECT COUNT(*) FROM {FCT} WHERE clave_categoria = 'total|0' AND NOT publicable""",
                severidad="aviso"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Contraste contra la referencia independiente (DuckDB sobre el CSV del INEI)
# MAGIC Tolerancias: 0,005 pp en tasas, 10 personas en niveles, 0,02 en CV (las mismas del ETL de referencia).

# COMMAND ----------

ref = pd.read_csv(RAIZ / "config" / "referencia_control_2025.csv", dtype={"id_geo": str})
spark.createDataFrame(ref).createOrReplaceTempView("referencia_control")
if 2025 in ctx.anios:
    resultados.append(q.expresion(
        spark, "contraste EPEN 2025 vs referencia DuckDB (tasas ±0,005 pp, niveles ±10, CV ±0,02)", FCT,
        f"""WITH g AS (
              SELECT id_geo,
                MAX(CASE WHEN id_indicador = 'PET' THEN valor END)               AS pet,
                MAX(CASE WHEN id_indicador = 'PET' THEN n_muestra END)           AS n_pet,
                MAX(CASE WHEN id_indicador = 'PEA' THEN valor END)               AS pea,
                MAX(CASE WHEN id_indicador = 'TASA_ACTIVIDAD' THEN valor END)    AS tasa_actividad,
                MAX(CASE WHEN id_indicador = 'TASA_OCUPACION' THEN valor END)    AS tasa_ocupacion,
                MAX(CASE WHEN id_indicador = 'TASA_INACTIVIDAD' THEN valor END)  AS tasa_inactividad,
                MAX(CASE WHEN id_indicador = 'TASA_INFORMALIDAD' THEN valor END) AS tasa_informalidad,
                MAX(CASE WHEN id_indicador = 'TASA_ACTIVIDAD' THEN cv END)       AS cv_tasa_actividad,
                MAX(CASE WHEN id_indicador = 'TASA_INFORMALIDAD' THEN cv END)    AS cv_tasa_informalidad
              FROM {FCT} WHERE anio = 2025 AND clave_categoria = 'total|0' GROUP BY id_geo)
            SELECT COUNT(*) FROM referencia_control r LEFT JOIN g USING (id_geo)
            WHERE g.id_geo IS NULL OR r.n_pet <> g.n_pet OR ABS(r.pet - g.pet) > 10 OR ABS(r.pea - g.pea) > 10
               OR ABS(r.tasa_actividad - g.tasa_actividad) > 0.005 OR ABS(r.tasa_ocupacion - g.tasa_ocupacion) > 0.005
               OR ABS(r.tasa_inactividad - g.tasa_inactividad) > 0.005
               OR ABS(r.tasa_informalidad - g.tasa_informalidad) > 0.005
               OR ABS(r.cv_tasa_actividad - g.cv_tasa_actividad) > 0.02
               OR ABS(r.cv_tasa_informalidad - g.cv_tasa_informalidad) > 0.02""",
        detalle=f"{len(ref)} dominios de referencia"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Fuentes externas: volumen, frescura y cuadre

# COMMAND ----------

BCRP = S("bcrp_mensual")
ultimo_anio = max(ctx.anios)
resultados += [
    q.expresion(spark, "BCRP: 26 series por familia regional (25 departamentos + total)", BCRP,
                f"""SELECT COUNT(*) FROM (SELECT familia, COUNT(DISTINCT serie_codigo) AS n FROM {BCRP}
                    WHERE familia <> 'macro_nacional' GROUP BY familia) WHERE n <> 26"""),
    q.expresion(spark, f"BCRP: frescura, cada serie con al menos 10 meses con dato en {ultimo_anio}", BCRP,
                f"""SELECT COUNT(*) FROM (SELECT serie_codigo, SUM(CAST(disponible AS INT)) AS meses FROM {BCRP}
                    WHERE anio = {ultimo_anio} GROUP BY serie_codigo) WHERE meses < 10""", severidad="aviso"),
    q.rango(spark, BCRP, "valor", 0, 1e9, filtro="valor IS NOT NULL AND familia <> 'macro_nacional'"),
    q.expresion(spark, "MINEM: suma de departamentos = fila TOTAL publicada en cada boletín", S("minem_empleo_mensual"),
                f"""SELECT COUNT(*) FROM (SELECT anio, mes, SUM(total) AS suma, MAX(total_publicado_mes) AS publicado
                    FROM {S('minem_empleo_mensual')} GROUP BY anio, mes) WHERE suma <> publicado"""),
    q.expresion(spark, "MINEM: al menos 11 boletines por año", S("minem_empleo_mensual"),
                f"""SELECT COUNT(*) FROM (SELECT anio, COUNT(DISTINCT mes) AS meses FROM {S('minem_empleo_mensual')}
                    GROUP BY anio) WHERE meses < 11""", severidad="aviso"),
    q.expresion(spark, "MIDAGRI: VBP anual cuadra con el control (2024 = 42 772,66; 2025 = 45 160,21)", S("midagri_vbp_mensual"),
                f"""SELECT COUNT(*) FROM (SELECT anio, SUM(vbp_mill_soles) AS vbp FROM {S('midagri_vbp_mensual')} GROUP BY anio) v
                    JOIN (SELECT 2024 AS anio, 42772.66 AS control UNION ALL SELECT 2025, 45160.21) c USING (anio)
                    WHERE ABS(v.vbp - c.control) > 0.05"""),
    q.relationships(spark, G("fct_contexto_anual"), "id_serie", G("dim_serie_externa"), "id_serie"),
    q.relationships(spark, G("fct_contexto_anual"), "id_geo", G("dim_geografia"), "id_geo"),
    q.expresion(spark, "cuarentena externa solo con motivos esperados (notas al pie del BEM)", S("externas_cuarentena"),
                f"SELECT COUNT(*) FROM {S('externas_cuarentena')} WHERE motivo <> 'etiqueta_no_departamento'",
                severidad="aviso"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Resultado

# COMMAND ----------

q.ejecutar_suite(spark, resultados, ctx.t("control", "bitacora_calidad"), ctx.run_id)
