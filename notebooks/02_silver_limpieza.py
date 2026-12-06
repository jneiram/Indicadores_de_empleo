# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: limpieza, tipado, recodificación y cuarentena
# MAGIC
# MAGIC | Tabla silver | Grano | Qué se hace |
# MAGIC |---|---|---|
# MAGIC | `silver.epen_personas` | persona-mes del **universo PET** | tipos, recodificaciones de las desagregaciones, banderas de condición de actividad, dominios geográficos, deduplicación |
# MAGIC | `silver.epen_cuarentena` | registro rechazado | registros del universo que violan una regla (con el motivo) |
# MAGIC | `silver.bcrp_mensual` | serie × mes | periodo en español → fecha, `n.d.` → nulo, calendario completo (los meses omitidos por la API quedan nulos y marcados) |
# MAGIC | `silver.minem_empleo_mensual` | departamento × mes | nombre → CCDD, se descartan notas al pie, un boletín por mes |
# MAGIC | `silver.midagri_vbp_mensual` | departamento × mes × tipo | mes en texto → número, suma de productos |
# MAGIC | `silver.externas_cuarentena` | registro rechazado | filas de BCRP/MINEM/MIDAGRI que no pasan una regla |
# MAGIC
# MAGIC **Universo (validado contra lo publicado por el INEI):** `OCUP300 ∈ {1,2,3,4}` y `FAC300_ANUAL` no nulo. Las filas fuera del
# MAGIC universo (menores de 14 años, no residentes, sobremuestra sin factor) **no son errores**: simplemente no entran.
# MAGIC Dentro del universo, una fila que rompe una regla va a cuarentena; si la cuarentena supera el **0,5 %** el
# MAGIC notebook se detiene (es mejor no publicar que publicar mal).

# COMMAND ----------

import sys
from pathlib import Path

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from indicadores_empleo import bcrp  # noqa: E402
from indicadores_empleo.entorno import Contexto  # noqa: E402
from indicadores_empleo.externas import CCDD_POR_NOMBRE, MESES_TEXTO  # noqa: E402
from indicadores_empleo.utilidades import registrar_paso, reemplazar_particion  # noqa: E402

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821
print(ctx.resumen())

T_BITACORA = ctx.t("control", "bitacora_ejecuciones")
ANIOS_SQL = ", ".join(str(a) for a in ctx.anios)
UMBRAL_CUARENTENA = 0.005
CCDD_VALIDOS = sorted({d["ccdd"] for d in ctx.config["geografia"]["dominios"] if d["nivel"] == "departamento"})
print("CCDD válidos en la EPEN:", CCDD_VALIDOS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. EPEN → `silver.epen_personas`
# MAGIC Recodificaciones (las mismas del tablero de referencia y de las publicaciones del INEI):
# MAGIC
# MAGIC | Variable silver | Origen | Regla |
# MAGIC |---|---|---|
# MAGIC | `sexo` | C207 | 1 Hombre · 2 Mujer |
# MAGIC | `grupo_edad` | C208 | 1 = 14–24 · 2 = 25–44 · 3 = 45 y más |
# MAGIC | `nivel_educativo` | C366 | 1 Primaria 1/ = {1,2,3,4,7} · 2 Secundaria = {5,6} · 3 Superior = 8–12 |
# MAGIC | `area` | AREA | 1 Urbana · 2 Rural |
# MAGIC | `categoria_ocupacion` | C310 (ocupados) | 1 Independiente {1,2} · 2 Dependiente {3,6,7,8} · 3 TFNR {4,9} |
# MAGIC | `tamano_empresa` | C317, C317A (ocupados) | 1 = 1–10 · 2 = 11–50 · 3 = 51 y más trabajadores |
# MAGIC | `rama` | C309_COD (CIIU Rev.4, ocupados) | división 01–09 → 5 Agricultura, pesca y minería · 10–33 → 1 Manufactura · 41–43 → 2 Construcción · 45–47 → 3 Comercio · resto → 4 Servicios |
# MAGIC | `es_pet`, `es_pea`, `es_ocupado`, `es_inactivo`, `es_informal` | OCUP300, Informal_P | PEA = 1–2 · ocupado = 1 · inactivo = 3–4 · informal = ocupado ∧ Informal_P = 1 |
# MAGIC | `geo_publicado` | CCDD, DIVISION_LIMA | 23 departamentos + `15_1` Lima Metropolitana y Callao + `15_2` Lima región |
# MAGIC | `geo_mapa` | CCDD | `15` = Lima con Callao (unidad del mapa y de las fuentes externas) |
# MAGIC | `estrato`, `upm` | CCDD, CONGLOMERADO | diseño muestral para el error estándar |
# MAGIC
# MAGIC **Incremental:** si la huella (`_sha256`) del año en bronze es la misma que la que ya tiene silver, el año no se reprocesa.

# COMMAND ----------

T_EPEN_B = ctx.t("bronze", "epen_microdatos")
T_PERSONAS = ctx.t("silver", "epen_personas")
T_CUAR_EPEN = ctx.t("silver", "epen_cuarentena")
ccdd_sql = ", ".join(f"'{c}'" for c in CCDD_VALIDOS)

SQL_PERSONAS = """
WITH base AS (
  SELECT
    CAST(_anio AS INT)                                  AS anio,
    TRY_CAST(MES AS INT)                                AS mes,
    NULLIF(TRIM(LLAVE_PANEL), '')                       AS llave_panel,
    NULLIF(TRIM(CONGLOMERADO), '')                      AS conglomerado,
    LPAD(NULLIF(TRIM(CCDD), ''), 2, '0')                AS ccdd,
    TRY_CAST(DIVISION_LIMA AS INT)                      AS division_lima,
    TRY_CAST(ESTRATO AS INT)                            AS estrato_muestral,
    TRY_CAST(AREA AS INT)                               AS area,
    TRY_CAST(C207 AS INT)                               AS sexo,
    TRY_CAST(C208 AS INT)                               AS edad,
    TRY_CAST(C366 AS INT)                               AS c366,
    TRY_CAST(OCUP300 AS INT)                            AS ocup300,
    TRY_CAST(Informal_P AS INT)                         AS informal_p,
    TRY_CAST(C310 AS INT)                               AS c310,
    TRY_CAST(C317 AS INT)                               AS c317,
    TRY_CAST(C317A AS INT)                              AS c317a,
    NULLIF(TRIM(C309_COD), '')                          AS c309_cod,
    TRY_CAST(FAC300_ANUAL AS DOUBLE)                    AS factor,
    _sha256
  FROM {bronze}
  WHERE _anio = {anio}
    AND TRIM(OCUP300) IN ('1', '2', '3', '4')
    AND NULLIF(TRIM(FAC300_ANUAL), '') IS NOT NULL
),
recodificada AS (
  SELECT *,
    CASE WHEN edad BETWEEN 14 AND 24 THEN 1 WHEN edad BETWEEN 25 AND 44 THEN 2 WHEN edad >= 45 THEN 3 END AS grupo_edad,
    CASE WHEN c366 IN (1, 2, 3, 4, 7) THEN 1 WHEN c366 IN (5, 6) THEN 2 WHEN c366 BETWEEN 8 AND 12 THEN 3 END AS nivel_educativo,
    CASE WHEN ocup300 = 1 THEN
      CASE WHEN c310 IN (1, 2) THEN 1 WHEN c310 IN (3, 6, 7, 8) THEN 2 WHEN c310 IN (4, 9) THEN 3 END
    END AS categoria_ocupacion,
    CASE WHEN ocup300 = 1 THEN
      CASE WHEN c317 = 1 AND c317a BETWEEN 1 AND 10 THEN 1
           WHEN c317 IN (1, 2) AND c317a BETWEEN 11 AND 50 THEN 2
           WHEN (c317 IN (3, 4, 5) AND c317a >= 51) OR (c317 = 5 AND c317a IS NULL) THEN 3 END
    END AS tamano_empresa,
    TRY_CAST(SUBSTR(LPAD(c309_cod, 4, '0'), 1, 2) AS INT) AS ciiu_division
  FROM base
),
completa AS (
  SELECT *,
    CASE WHEN ocup300 = 1 THEN
      CASE WHEN ciiu_division BETWEEN 1 AND 9 THEN 5
           WHEN ciiu_division BETWEEN 10 AND 33 THEN 1
           WHEN ciiu_division BETWEEN 41 AND 43 THEN 2
           WHEN ciiu_division BETWEEN 45 AND 47 THEN 3
           WHEN ciiu_division IS NOT NULL THEN 4 END
    END AS rama,
    1                                                      AS es_pet,
    CAST(ocup300 IN (1, 2) AS INT)                         AS es_pea,
    CAST(ocup300 = 1 AS INT)                               AS es_ocupado,
    CAST(ocup300 = 2 AS INT)                               AS es_desocupado,
    CAST(ocup300 IN (3, 4) AS INT)                         AS es_inactivo,
    CAST(ocup300 = 1 AND informal_p = 1 AS INT)            AS es_informal,
    'PE'                                                   AS geo_nacional,
    CASE WHEN ccdd = '15' THEN CONCAT('15_', CAST(division_lima AS STRING)) ELSE ccdd END AS geo_publicado,
    CASE WHEN ccdd = '15' THEN '15' END                    AS geo_mapa,
    ccdd                                                   AS estrato,
    conglomerado                                           AS upm,
    ROW_NUMBER() OVER (PARTITION BY anio, mes, llave_panel ORDER BY conglomerado) AS _orden_clave
  FROM recodificada
)
SELECT *,
  CONCAT_WS(',',
    IF(factor IS NULL OR factor <= 0, 'factor_invalido', NULL),
    IF(mes IS NULL OR mes NOT BETWEEN 1 AND 12, 'mes_invalido', NULL),
    IF(llave_panel IS NULL, 'llave_nula', NULL),
    IF(upm IS NULL, 'upm_nula', NULL),
    IF(ccdd IS NULL OR ccdd NOT IN ({ccdd}), 'ccdd_invalido', NULL),
    IF(ccdd = '15' AND (division_lima IS NULL OR division_lima NOT IN (1, 2)), 'division_lima_invalida', NULL),
    IF(sexo IS NULL OR sexo NOT IN (1, 2), 'sexo_invalido', NULL),
    IF(edad IS NULL OR edad < 14, 'edad_fuera_de_pet', NULL),
    IF(area IS NULL OR area NOT IN (1, 2), 'area_invalida', NULL),
    IF(nivel_educativo IS NULL, 'nivel_educativo_invalido', NULL),
    IF(ocup300 = 1 AND (informal_p IS NULL OR informal_p NOT IN (1, 2)), 'informalidad_sin_dato', NULL),
    IF(_orden_clave > 1, 'duplicado', NULL)
  ) AS motivo
FROM completa
"""


def huellas(tabla: str, columna_anio: str, anio: int) -> set:
    if not spark.catalog.tableExists(tabla):
        return set()
    return {r[0] for r in spark.sql(f"SELECT DISTINCT _sha256 FROM {tabla} WHERE {columna_anio} = {anio}").collect()}


for anio in ctx.anios:
    huella_bronze = huellas(T_EPEN_B, "_anio", anio)
    if not huella_bronze:
        raise ValueError(f"bronze no tiene la EPEN {anio}: corra 01_bronze_ingesta")
    if huellas(T_PERSONAS, "anio", anio) == huella_bronze:
        print(f"EPEN {anio}: silver ya está al día con bronze (sha256 {next(iter(huella_bronze))[:12]}…)")
        continue

    todo = spark.sql(SQL_PERSONAS.format(bronze=T_EPEN_B, anio=anio, ccdd=ccdd_sql))
    universo = todo.count()
    cuarentena = todo.where("motivo <> ''")
    n_cuarentena = cuarentena.count()
    proporcion = n_cuarentena / universo if universo else 1.0
    print(f"EPEN {anio}: universo {universo:,} · cuarentena {n_cuarentena:,} ({proporcion:.3%})")
    if n_cuarentena:
        cuarentena.groupBy("motivo").count().orderBy(F.desc("count")).show(truncate=False)
    if proporcion > UMBRAL_CUARENTENA:
        registrar_paso(spark, T_BITACORA, ctx.run_id, "02_silver.epen", f"cuarentena {proporcion:.3%} > umbral", n_cuarentena, "ERROR")
        raise ValueError(f"EPEN {anio}: la cuarentena ({proporcion:.3%}) supera el umbral de {UMBRAL_CUARENTENA:.1%}")

    personas = (todo.where("motivo = ''").drop("motivo", "_orden_clave")
                .withColumn("_procesado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
    reemplazar_particion(personas, T_PERSONAS, "anio", [anio],
                         comentario="EPEN: personas del universo PET (14+ años con factor anual), tipadas y recodificadas")
    reemplazar_particion(
        cuarentena.select("anio", "mes", "llave_panel", "ccdd", "conglomerado", "motivo", "_sha256")
        .withColumn("_detectado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)),
        T_CUAR_EPEN, "anio", [anio], comentario="EPEN: registros del universo rechazados por reglas de calidad (con motivo)")
    registrar_paso(spark, T_BITACORA, ctx.run_id, "02_silver.epen", f"EPEN {anio} a silver; cuarentena {n_cuarentena}", universo - n_cuarentena)

spark.sql(f"""
SELECT anio, COUNT(*) AS registros, ROUND(SUM(factor)) AS pet, ROUND(SUM(factor * es_pea)) AS pea,
       ROUND(100 * SUM(factor * es_pea) / SUM(factor), 2) AS tasa_actividad,
       ROUND(100 * SUM(factor * es_informal) / SUM(factor * es_ocupado), 2) AS tasa_informalidad
FROM {T_PERSONAS} GROUP BY anio ORDER BY anio""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. BCRP → `silver.bcrp_mensual`
# MAGIC El parseo de periodos (`Ene.2024`, `Set.2024`/`Sep.2024`) y de valores (`n.d.`) reutiliza las funciones puras de
# MAGIC `indicadores_empleo.bcrp`, que tienen pruebas unitarias (`tests/test_bcrp.py`). Son ~2 000 filas: se procesan en el driver.
# MAGIC Después se arma el **calendario completo** serie × mes y se une por la izquierda: un mes que la API omitió queda
# MAGIC con `valor` nulo y `disponible = false`, en vez de desaparecer.

# COMMAND ----------

T_BCRP_B = ctx.t("bronze", "bcrp_raw")
T_BCRP_S = ctx.t("silver", "bcrp_mensual")
T_CUAR_EXT = ctx.t("silver", "externas_cuarentena")

catalogo_series = []
for grupo in bcrp.grupos_de_config(ctx.config["bcrp"]):
    for codigo, ccdd in grupo["ccdd_por_codigo"].items():
        catalogo_series.append((codigo, grupo["grupo"], grupo["familia"], ccdd, grupo["metadatos"]["nombre"],
                                grupo["metadatos"]["unidad"], grupo["metadatos"]["regla_anual"]))
df_catalogo = spark.createDataFrame(
    catalogo_series, "serie_codigo STRING, grupo STRING, familia STRING, ccdd STRING, nombre STRING, unidad STRING, regla_anual STRING")

validas, rechazadas = [], []
for fila in spark.table(T_BCRP_B).select("grupo", "serie_codigo", "serie_nombre", "periodo_crudo", "valor_crudo", "origen").collect():
    clave = f"{fila.grupo}|{fila.serie_codigo}|{fila.periodo_crudo}"
    if fila.serie_codigo is None:
        rechazadas.append(("bcrp", clave, "serie_no_reconocida", f"{fila.serie_nombre}"))
        continue
    try:
        fecha, frecuencia = bcrp.parsear_periodo(fila.periodo_crudo)
    except ValueError as error:
        rechazadas.append(("bcrp", clave, "periodo_invalido", str(error)))
        continue
    if frecuencia != "M":
        rechazadas.append(("bcrp", clave, "frecuencia_no_mensual", frecuencia))
        continue
    valor = bcrp.parsear_valor(fila.valor_crudo)
    es_nd = fila.valor_crudo is not None and fila.valor_crudo.strip().lower() in bcrp.VALORES_NULOS
    if valor is None and not es_nd and fila.valor_crudo is not None:
        rechazadas.append(("bcrp", clave, "valor_no_numerico", fila.valor_crudo))
        continue
    if fecha.year in ctx.anios:
        validas.append((fila.serie_codigo, fecha, valor, es_nd, fila.origen))

df_valores = spark.createDataFrame(validas, "serie_codigo STRING, fecha DATE, valor DOUBLE, es_nd BOOLEAN, origen STRING")
calendario = spark.sql(f"""
SELECT make_date(a.anio, m.mes, 1) AS fecha
FROM (SELECT explode(array({ANIOS_SQL})) AS anio) a CROSS JOIN (SELECT explode(sequence(1, 12)) AS mes) m""")

bcrp_mensual = (df_catalogo.crossJoin(calendario)
                .join(df_valores, ["serie_codigo", "fecha"], "left")
                .withColumn("anio", F.year("fecha")).withColumn("mes", F.month("fecha"))
                .withColumn("disponible", F.col("valor").isNotNull())
                .withColumn("es_nd", F.coalesce("es_nd", F.lit(False)))
                .withColumn("_procesado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
reemplazar_particion(bcrp_mensual, T_BCRP_S, "anio", ctx.anios,
                     comentario="BCRP: serie × mes con calendario completo; n.d. y meses omitidos quedan nulos (disponible=false)")
n_bcrp = bcrp_mensual.count()
registrar_paso(spark, T_BITACORA, ctx.run_id, "02_silver.bcrp", f"{len(validas)} valores, {len(rechazadas)} rechazados", n_bcrp)
spark.sql(f"""SELECT familia, anio, COUNT(DISTINCT serie_codigo) AS series, SUM(CAST(disponible AS INT)) AS con_dato, COUNT(*) AS celdas
              FROM {T_BCRP_S} GROUP BY familia, anio ORDER BY familia, anio""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. MINEM (BEM, Tabla 10) → `silver.minem_empleo_mensual`
# MAGIC - El nombre del departamento se normaliza (mayúsculas, sin tildes) y se traduce a CCDD. Las etiquetas que no son
# MAGIC   departamentos (notas al pie «3», «8» que aparecen en algunos boletines) van a cuarentena con su motivo.
# MAGIC - Si un mismo mes llegara en dos archivos (reedición del boletín), se queda el último ingerido.

# COMMAND ----------

T_BEM_B = ctx.t("bronze", "minem_bem_empleo")
T_BEM_S = ctx.t("silver", "minem_empleo_mensual")
df_ccdd = spark.createDataFrame(list(CCDD_POR_NOMBRE.items()), "depto_norm STRING, ccdd STRING")

bem = (spark.table(T_BEM_B).where(F.col("anio").isin(ctx.anios))
       .withColumn("depto_norm", F.upper(F.regexp_replace(F.trim(
           F.translate("departamento", "ÁÉÍÓÚÜÑáéíóúüñ", "AEIOUUNaeiouun")), r"\s+", " ")))
       .join(df_ccdd, "depto_norm", "left")
       .withColumn("varones_n", F.expr("try_cast(varones AS DOUBLE)"))
       .withColumn("mujeres_n", F.expr("try_cast(mujeres AS DOUBLE)"))
       .withColumn("total_n", F.expr("try_cast(total AS DOUBLE)")))
ultimo = Window.partitionBy("anio", "mes").orderBy(F.desc("_ingestado_en"), F.desc("archivo"))
bem = bem.withColumn("_rango", F.dense_rank().over(ultimo)).where("_rango = 1")

bem_rechazo = bem.where("ccdd IS NULL OR total_n IS NULL OR total_n < 0").select(
    F.lit("minem_bem").alias("fuente"),
    F.concat_ws("|", "archivo", "orden").alias("clave"),
    F.when(F.col("ccdd").isNull(), "etiqueta_no_departamento").otherwise("total_invalido").alias("motivo"),
    F.concat_ws("|", "departamento", "total").alias("registro"))
bem_ok = (bem.where("ccdd IS NOT NULL AND total_n IS NOT NULL AND total_n >= 0")
          .groupBy("anio", "mes", "ccdd", "archivo")
          .agg(F.sum("varones_n").cast("long").alias("varones"), F.sum("mujeres_n").cast("long").alias("mujeres"),
               F.sum("total_n").cast("long").alias("total"),
               F.first(F.expr("try_cast(total_publicado AS DOUBLE)")).cast("long").alias("total_publicado_mes"))
          .withColumn("fecha", F.make_date("anio", "mes", F.lit(1)))
          .withColumn("_procesado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
reemplazar_particion(bem_ok, T_BEM_S, "anio", ctx.anios,
                     comentario="MINEM BEM Tabla 10: empleo directo en minería por departamento (CCDD) y mes, varones/mujeres/total")
registrar_paso(spark, T_BITACORA, ctx.run_id, "02_silver.minem", "empleo minero mensual", bem_ok.count())
spark.sql(f"""SELECT anio, COUNT(DISTINCT mes) AS meses, COUNT(DISTINCT ccdd) AS deptos, SUM(total) AS suma_deptos
              FROM {T_BEM_S} GROUP BY anio ORDER BY anio""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MIDAGRI (VBP) → `silver.midagri_vbp_mensual`
# MAGIC Una fila por departamento × mes × tipo (agrícola/pecuario) con la **suma** del VBP (millones de S/ a precios
# MAGIC constantes) y de la producción. No se deduplica: el archivo trae sub-registros por producto que se suman (así lo
# MAGIC trabaja el propio MIDAGRI). Callao no tiene filas: el VBP de Lima lo incluye.

# COMMAND ----------

T_VBP_B = ctx.t("bronze", "midagri_vbp")
T_VBP_S = ctx.t("silver", "midagri_vbp_mensual")
mapa_meses = F.create_map(*[x for k, v in MESES_TEXTO.items() for x in (F.lit(k), F.lit(v))])

vbp = (spark.table(T_VBP_B).where(F.col("_anio").isin(ctx.anios))
       .withColumn("anio", F.col("_anio"))
       .withColumn("mes", mapa_meses[F.upper(F.trim(F.translate("MES", "ÁÉÍÓÚáéíóú", "AEIOUaeiou")))])
       .withColumn("ccdd", F.lpad(F.expr("CAST(try_cast(COD_DEPARTAMENTO AS DOUBLE) AS INT)").cast("string"), 2, "0"))
       .withColumn("tipo", F.upper(F.trim(F.translate("TIPO", "ÁÉÍÓÚáéíóú", "AEIOUaeiou"))))
       .withColumn("vbp_n", F.expr("try_cast(VBP AS DOUBLE)"))
       .withColumn("produccion_n", F.expr("try_cast(PRODUCCION AS DOUBLE)")))
condicion_ok = (F.col("mes").isNotNull() & F.col("ccdd").isin(CCDD_VALIDOS) & F.col("vbp_n").isNotNull()
                & (F.col("vbp_n") >= 0) & F.col("tipo").isin("AGRICOLA", "PECUARIO"))
vbp_rechazo = vbp.where(~condicion_ok).select(
    F.lit("midagri_vbp").alias("fuente"),
    F.concat_ws("|", "ANIO", "COD_DEPARTAMENTO", "PRODUCTO", "MES").alias("clave"),
    F.when(F.col("mes").isNull(), "mes_invalido").when(~F.col("ccdd").isin(CCDD_VALIDOS), "ccdd_invalido")
     .when(~F.col("tipo").isin("AGRICOLA", "PECUARIO"), "tipo_invalido").otherwise("vbp_invalido").alias("motivo"),
    F.concat_ws("|", "DEPARTAMENTO", "VBP", "TIPO").alias("registro"))
vbp_ok = (vbp.where(condicion_ok)
          .groupBy("anio", "mes", "ccdd", "tipo")
          .agg(F.sum("vbp_n").alias("vbp_mill_soles"), F.sum("produccion_n").alias("produccion_t"),
               F.count("*").alias("registros"))
          .withColumn("fecha", F.make_date("anio", "mes", F.lit(1)))
          .withColumn("_procesado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
reemplazar_particion(vbp_ok, T_VBP_S, "anio", ctx.anios,
                     comentario="MIDAGRI: VBP agropecuario (millones S/ constantes) por departamento, mes y tipo")
registrar_paso(spark, T_BITACORA, ctx.run_id, "02_silver.midagri", "VBP mensual", vbp_ok.count())
spark.sql(f"""SELECT anio, COUNT(DISTINCT mes) AS meses, COUNT(DISTINCT ccdd) AS deptos, ROUND(SUM(vbp_mill_soles), 2) AS vbp_total
              FROM {T_VBP_S} GROUP BY anio ORDER BY anio""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Cuarentena de fuentes externas
# MAGIC Se reemplaza en cada corrida (refleja el estado actual de bronze). Lo esperado: unas pocas notas al pie del BEM.

# COMMAND ----------

esquema_cuar = "fuente STRING, clave STRING, motivo STRING, registro STRING"
cuar_ext = (spark.createDataFrame(rechazadas, esquema_cuar).unionByName(bem_rechazo).unionByName(vbp_rechazo)
            .withColumn("_detectado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
cuar_ext.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_CUAR_EXT)
spark.sql(f"SELECT fuente, motivo, COUNT(*) AS filas FROM {T_CUAR_EXT} GROUP BY fuente, motivo ORDER BY fuente").show(truncate=False)
