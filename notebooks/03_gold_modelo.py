# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: modelo estrella, estimaciones con su precisión y marts
# MAGIC
# MAGIC ```
# MAGIC                    dim_indicador        dim_anio          dim_categoria ── dim_desagregacion
# MAGIC                          \                 |                  /
# MAGIC  dim_geografia ──── fct_empleo_departamental (anio × dominio × indicador × categoría)
# MAGIC        |
# MAGIC        └────────── fct_contexto_anual / fct_contexto_mensual ──── dim_serie_externa
# MAGIC                    (BCRP, MINEM, MIDAGRI por dominio y periodo)
# MAGIC ```
# MAGIC
# MAGIC **Estimación.** Cada celda es un total (PET, PEA) o una razón (tasas) de totales ponderados con el factor anual.
# MAGIC Su error estándar se calcula por **linealización de Taylor** con el diseño de la EPEN (estrato = departamento,
# MAGIC UPM = conglomerado), como Stata `svy` o R `survey`. Con el CV se aplica la regla de publicación del tablero:
# MAGIC menos de 30 casos o CV > 30 % → **suprimido**; CV > 15 % → **referencial (†)**.
# MAGIC
# MAGIC **Marts** (responden preguntas de negocio): ranking de informalidad, brecha de género y contexto departamental
# MAGIC (EPEN cruzada con BCRP, MINEM y MIDAGRI).

# COMMAND ----------

import sys
from datetime import datetime, timezone
from pathlib import Path

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from indicadores_empleo import bcrp  # noqa: E402
from indicadores_empleo.entorno import Contexto  # noqa: E402
from indicadores_empleo.estimacion import apilar, clasificar_confiabilidad, estimar  # noqa: E402
from indicadores_empleo.utilidades import registrar_paso, reemplazar_particion, reemplazar_tabla  # noqa: E402

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821
print(ctx.resumen())

T_BITACORA = ctx.t("control", "bitacora_ejecuciones")
G = lambda tabla: ctx.t("gold", tabla)  # noqa: E731
GEO = ctx.config["geografia"]["dominios"]
INDICADORES = ctx.config["indicadores"]["indicadores"]
DESAGREGACIONES = ctx.config["desagregaciones"]["desagregaciones"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dimensiones (salen de `config/*.json`: ningún catálogo está escrito a mano en el código)

# COMMAND ----------

dim_geografia = spark.createDataFrame(
    [(d["id_geo"], d["ccdd"], d["nombre"], d["nivel"], d["orden"], d["publicado"], d["unidad_mapa"],
      d["nombre_mapa"], f"{d['nombre_mapa']}, Perú" if d["nombre_mapa"] else None,
      ",".join(d["ccdd_externos"]), d.get("nota")) for d in GEO],
    "id_geo STRING, ccdd STRING, dominio STRING, nivel STRING, orden INT, publicado BOOLEAN, unidad_mapa BOOLEAN, "
    "nombre_mapa STRING, ubicacion_mapa STRING, ccdd_externos STRING, nota STRING")
reemplazar_tabla(dim_geografia, G("dim_geografia"),
                 "Dominios: Nacional, 25 dominios publicados (Lima en dos) y Lima con Callao (unidad del mapa y de fuentes externas)")

dim_indicador = spark.createDataFrame(
    [(i["id"], i["nombre"], i["nombre_corto"], i["tipo"], i["unidad"], i["orden"], i["definicion"],
      i["numerador"], i["denominador"]) for i in INDICADORES],
    "id_indicador STRING, indicador STRING, indicador_corto STRING, tipo STRING, unidad STRING, orden INT, "
    "definicion STRING, numerador STRING, denominador STRING")
reemplazar_tabla(dim_indicador, G("dim_indicador"), "Los 6 indicadores del alcance con su definición")

dim_desagregacion = spark.createDataFrame(
    [(d["id"], d["nombre"], d["orden"], bool(d.get("solo_ocupados", False)), d.get("nota")) for d in DESAGREGACIONES],
    "id_desagregacion STRING, desagregacion STRING, orden INT, solo_ocupados BOOLEAN, nota STRING")
reemplazar_tabla(dim_desagregacion, G("dim_desagregacion"), "Desagregaciones disponibles")

dim_categoria = spark.createDataFrame(
    [(f"{d['id']}|{c['codigo']}", d["id"], d["nombre"], d["orden"], c["codigo"], c["nombre"], c["orden"],
      d["orden"] * 100 + c["orden"]) for d in DESAGREGACIONES for c in d["categorias"]],
    "clave_categoria STRING, id_desagregacion STRING, desagregacion STRING, orden_desagregacion INT, "
    "codigo_categoria STRING, categoria STRING, orden_categoria INT, orden_global INT")
reemplazar_tabla(dim_categoria, G("dim_categoria"), "Categorías de cada desagregación (clave = desagregacion|codigo)")

dim_anio = spark.createDataFrame([(a, str(a), True) for a in ctx.anios], "anio INT, etiqueta STRING, es_completo BOOLEAN")
reemplazar_tabla(dim_anio, G("dim_anio"), "Años del alcance")

nombres_mes = ["Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Set", "Oct", "Nov", "Dic"]
dim_mes = spark.createDataFrame(
    [(datetime(a, m, 1).date(), a, m, nombres_mes[m - 1], f"{nombres_mes[m - 1]} {a}") for a in ctx.anios for m in range(1, 13)],
    "fecha DATE, anio INT, mes INT, nombre_mes STRING, etiqueta STRING")
reemplazar_tabla(dim_mes, G("dim_mes"), "Calendario mensual de las fuentes externas")
print("dimensiones listas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Estimaciones EPEN → `gold.fct_empleo_estimaciones`
# MAGIC 1. `apilar`: cada persona se repite una vez por dominio (Nacional, dominio publicado y, en Lima, Lima con Callao) y por
# MAGIC    desagregación (total, sexo, edad, educación, área y, para ocupados, categoría, tamaño de empresa y rama).
# MAGIC 2. `estimar`: totales ponderados y error estándar por linealización (n_h = UPM del estrato en el universo completo).
# MAGIC 3. Se conservan solo las combinaciones indicador × desagregación del alcance (`config/indicadores.json`).
# MAGIC
# MAGIC **Incremental:** solo se reestima un año si su huella en silver cambió (`_sha256_origen`).

# COMMAND ----------

T_PERSONAS = ctx.t("silver", "epen_personas")
T_EST = G("fct_empleo_estimaciones")


def huella_silver(anio: int) -> set:
    return {r[0] for r in spark.sql(f"SELECT DISTINCT _sha256 FROM {T_PERSONAS} WHERE anio = {anio}").collect()}


def huella_gold(anio: int) -> set:
    if not spark.catalog.tableExists(T_EST):
        return set()
    return {r[0] for r in spark.sql(f"SELECT DISTINCT _sha256_origen FROM {T_EST} WHERE anio = {anio}").collect()}


anios_a_estimar = [a for a in ctx.anios if huella_silver(a) != huella_gold(a)]
print("años a estimar:", anios_a_estimar or "ninguno (gold al día)")

if anios_a_estimar:
    personas = spark.table(T_PERSONAS).where(F.col("anio").isin(anios_a_estimar))
    columnas_desag = {d["id"]: d["columna"] for d in DESAGREGACIONES if d["columna"]}
    apiladas = apilar(personas, ["geo_nacional", "geo_publicado", "geo_mapa"], columnas_desag)
    componentes = ["es_pet", "es_pea", "es_ocupado", "es_inactivo", "es_informal"]
    T_TMP = G("_tmp_por_upm")

    def materializar(df):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T_TMP)
        return spark.table(T_TMP)

    estimaciones = estimar(personas, apiladas, componentes,
                           [{"id": i["id"], "numerador": i["numerador"], "denominador": i["denominador"],
                             "escala": i["escala"]} for i in INDICADORES],
                           materializar=materializar)
    alcance = spark.createDataFrame([(i["id"], d) for i in INDICADORES for d in i["desagregaciones"]],
                                    "id_indicador STRING, desagregacion STRING")
    huellas = spark.createDataFrame([(a, sorted(huella_silver(a))[0]) for a in anios_a_estimar],
                                    "anio INT, _sha256_origen STRING")
    resultado = (clasificar_confiabilidad(estimaciones.join(alcance, ["id_indicador", "desagregacion"]))
                 .withColumnRenamed("desagregacion", "id_desagregacion")
                 .withColumnRenamed("categoria", "codigo_categoria")
                 .join(huellas, "anio")
                 .withColumn("_calculado_en", F.current_timestamp())
                 .withColumn("_run_id", F.lit(ctx.run_id)))
    reemplazar_particion(resultado, T_EST, "anio", anios_a_estimar,
                         comentario="EPEN: estimaciones anuales con ee, CV, IC 95 % y confiabilidad (linealización de Taylor)")
    spark.sql(f"DROP TABLE IF EXISTS {T_TMP}")
    registrar_paso(spark, T_BITACORA, ctx.run_id, "03_gold.estimaciones", f"años {anios_a_estimar}",
                   spark.table(T_EST).where(F.col("anio").isin(anios_a_estimar)).count())

spark.sql(f"""SELECT anio, id_indicador, COUNT(*) AS celdas, SUM(CAST(publicable AS INT)) AS publicables,
                     SUM(CAST(confiabilidad = 'referencial' AS INT)) AS referenciales
              FROM {T_EST} GROUP BY anio, id_indicador ORDER BY anio, id_indicador""").show(50)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Hecho principal → `gold.fct_empleo_departamental`
# MAGIC Sobre las estimaciones se agregan las columnas que el tablero necesita:
# MAGIC - `valor_anterior` y `variacion_anual`: en **puntos porcentuales** para tasas y en **%** para niveles; solo si las dos
# MAGIC   celdas son publicables.
# MAGIC - `puesto` entre los **24 departamentos** (Lima con Callao), de mayor a menor, y `cambio_puesto` frente al año anterior
# MAGIC   (positivo = sube en el ranking).
# MAGIC - `marca`: «—» suprimido, «†» referencial.

# COMMAND ----------

est = spark.table(T_EST).withColumn("clave_categoria", F.concat_ws("|", "id_desagregacion", "codigo_categoria"))
tipos = dim_indicador.select("id_indicador", "tipo")
mapa = dim_geografia.where("unidad_mapa").select("id_geo").withColumn("es_unidad_mapa", F.lit(True))
celda = ["id_geo", "id_indicador", "id_desagregacion", "codigo_categoria"]

anterior = est.select(*celda, (F.col("anio") + 1).alias("anio"), F.col("valor").alias("valor_anterior"),
                      F.col("publicable").alias("publicable_anterior"))
ranking = Window.partitionBy("anio", "id_indicador", "id_desagregacion", "codigo_categoria").orderBy(F.desc("valor"))

fct = (est.join(tipos, "id_indicador").join(anterior, [*celda, "anio"], "left").join(mapa, "id_geo", "left")
       .withColumn("es_unidad_mapa", F.coalesce("es_unidad_mapa", F.lit(False)))
       .withColumn("variacion_anual", F.when(
           F.col("publicable") & F.coalesce("publicable_anterior", F.lit(False)),
           F.when(F.col("tipo") == "tasa", F.col("valor") - F.col("valor_anterior"))
            .otherwise((F.col("valor") / F.col("valor_anterior") - 1) * 100)))
       .withColumn("unidad_variacion", F.when(F.col("tipo") == "tasa", F.lit("pp")).otherwise(F.lit("%")))
       .withColumn("marca", F.when(F.col("confiabilidad") == "suprimido", "—")
                   .when(F.col("confiabilidad") == "referencial", "†").otherwise("")))

rankeable = fct.where("es_unidad_mapa AND publicable")
puestos = rankeable.select(*celda, "anio", F.rank().over(ranking).alias("puesto"))
puestos_prev = puestos.select(*celda, (F.col("anio") + 1).alias("anio"), F.col("puesto").alias("puesto_anterior"))
fct = (fct.join(puestos, [*celda, "anio"], "left").join(puestos_prev, [*celda, "anio"], "left")
       .withColumn("cambio_puesto", F.col("puesto_anterior") - F.col("puesto"))
       .select("anio", "id_geo", "id_indicador", "id_desagregacion", "codigo_categoria", "clave_categoria",
               "valor", "numerador", "denominador", "n_muestra", "n_upm", "ee", "cv", "ic_inferior", "ic_superior",
               "confiabilidad", "publicable", "marca", "valor_anterior", "variacion_anual", "unidad_variacion",
               "es_unidad_mapa", "puesto", "puesto_anterior", "cambio_puesto", "_calculado_en"))
reemplazar_tabla(fct, G("fct_empleo_departamental"),
                 "Hecho principal: indicador por año, dominio y categoría, con precisión, confiabilidad, variación anual y puesto")
registrar_paso(spark, T_BITACORA, ctx.run_id, "03_gold.fct_empleo", "hecho principal", spark.table(G("fct_empleo_departamental")).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Contexto externo → `gold.fct_contexto_mensual`, `gold.fct_contexto_anual`, `gold.dim_serie_externa`
# MAGIC Las tres fuentes se llevan al mismo grano (serie × dominio × mes) y a los **mismos dominios** de la EPEN:
# MAGIC `00` → `PE` (Nacional) y **Callao (07) se suma a Lima (15)**, porque en la EPEN Lima incluye al Callao.
# MAGIC Para el agregado anual se usa la regla de cada serie: `promedio` (stocks como afiliados o empleo), `cierre` (saldos a fin
# MAGIC de año) o `suma` (flujos como el VBP). `n_meses` y `es_parcial` dejan a la vista los meses faltantes (p. ej. el BEM de octubre de 2025).

# COMMAND ----------

def id_geo_externo(col):
    return F.when(col == "00", "PE").when(col == "07", "15").otherwise(col)


series = []
for grupo in bcrp.grupos_de_config(ctx.config["bcrp"]):
    m = grupo["metadatos"]
    regional = grupo["familia"] != "macro_nacional"
    id_serie = f"BCRP_{grupo['grupo'].upper()}"
    codigos = sorted(grupo["codigos"])
    series.append((id_serie, "BCRP", grupo["familia"], m["nombre"], m["unidad"], "M", m["regla_anual"],
                   f"{codigos[0]}…{codigos[-1]}" if regional else codigos[0],
                   "departamental" if regional else "nacional", m.get("descripcion", m["nombre"]),
                   "BCRP · BCRPData (API)"))
series += [
    ("MINEM_EMPLEO_MINERO", "MINEM", "empleo_minero", "Empleo directo en minería", "trabajadores", "M", "promedio", None,
     "departamental", "Trabajadores en unidades mineras (Tabla 10 del Boletín Estadístico Minero); promedio de los meses publicados.",
     "MINEM · Boletín Estadístico Minero"),
    ("MINEM_EMPLEO_MINERO_MUJERES", "MINEM", "empleo_minero", "Empleo directo en minería: mujeres", "trabajadoras", "M",
     "promedio", None, "departamental", "Trabajadoras en unidades mineras (Tabla 10 del BEM).", "MINEM · Boletín Estadístico Minero"),
    ("MIDAGRI_VBP", "MIDAGRI", "vbp", "Valor bruto de la producción agropecuaria", "millones S/ constantes", "M", "suma",
     None, "departamental", "VBP agrícola + pecuario a precios constantes; suma de los meses.", "MIDAGRI · SIEA"),
    ("MIDAGRI_VBP_AGRICOLA", "MIDAGRI", "vbp", "VBP agrícola", "millones S/ constantes", "M", "suma", None,
     "departamental", "VBP del subsector agrícola.", "MIDAGRI · SIEA"),
    ("MIDAGRI_VBP_PECUARIO", "MIDAGRI", "vbp", "VBP pecuario", "millones S/ constantes", "M", "suma", None,
     "departamental", "VBP del subsector pecuario.", "MIDAGRI · SIEA"),
]
dim_serie = spark.createDataFrame(series, "id_serie STRING, fuente STRING, familia STRING, serie STRING, unidad STRING, "
                                          "frecuencia STRING, regla_anual STRING, codigo_api STRING, ambito STRING, "
                                          "descripcion STRING, cita STRING")
reemplazar_tabla(dim_serie, G("dim_serie_externa"), "Series externas: BCRP (API), MINEM y MIDAGRI, con su regla anual")

# BCRP: serie regional = familia; Lima + Callao se suman (solo si los dos tienen dato).
bcrp_m = (spark.table(ctx.t("silver", "bcrp_mensual"))
          .withColumn("id_serie", F.concat(F.lit("BCRP_"), F.upper(F.when(F.col("familia") == "macro_nacional",
                                                                           F.col("serie_codigo")).otherwise(F.col("familia")))))
          .withColumn("id_geo", id_geo_externo(F.col("ccdd")))
          .groupBy("id_serie", "id_geo", "fecha")
          .agg(F.when(F.count("valor") == F.count("*"), F.sum("valor")).alias("valor")))

# MINEM: un departamento ausente en un boletín publicado vale 0; el mes sin boletín (oct-2025) no existe.
bem = spark.table(ctx.t("silver", "minem_empleo_mensual")).withColumn("id_geo", id_geo_externo(F.col("ccdd")))
meses_bem = bem.select("fecha").distinct()
geos_dep = dim_geografia.where("unidad_mapa").select("id_geo")
bem_dep = (meses_bem.crossJoin(geos_dep)
           .join(bem.groupBy("fecha", "id_geo").agg(F.sum("total").alias("total"), F.sum("mujeres").alias("mujeres")),
                 ["fecha", "id_geo"], "left")
           .fillna(0, ["total", "mujeres"]))
bem_pe = bem_dep.groupBy("fecha").agg(F.sum("total").alias("total"), F.sum("mujeres").alias("mujeres")).withColumn("id_geo", F.lit("PE"))
bem_todo = bem_dep.unionByName(bem_pe)
minem_m = (bem_todo.select(F.lit("MINEM_EMPLEO_MINERO").alias("id_serie"), "id_geo", "fecha", F.col("total").cast("double").alias("valor"))
           .unionByName(bem_todo.select(F.lit("MINEM_EMPLEO_MINERO_MUJERES").alias("id_serie"), "id_geo", "fecha",
                                        F.col("mujeres").cast("double").alias("valor"))))

# MIDAGRI: total y por tipo; Nacional = suma de departamentos.
vbp = spark.table(ctx.t("silver", "midagri_vbp_mensual"))
vbp_serie = vbp.withColumn("id_serie", F.concat(F.lit("MIDAGRI_VBP_"), F.col("tipo")))
vbp_total = vbp.withColumn("id_serie", F.lit("MIDAGRI_VBP"))
vbp_dep = vbp_serie.unionByName(vbp_total).groupBy("id_serie", "ccdd", "fecha").agg(F.sum("vbp_mill_soles").alias("valor"))
vbp_m = (vbp_dep.select("id_serie", F.col("ccdd").alias("id_geo"), "fecha", "valor")
         .unionByName(vbp_dep.groupBy("id_serie", "fecha").agg(F.sum("valor").alias("valor")).withColumn("id_geo", F.lit("PE"))))

contexto_m = (bcrp_m.unionByName(minem_m).unionByName(vbp_m)
              .withColumn("anio", F.year("fecha")).withColumn("mes", F.month("fecha"))
              .where(F.col("anio").isin(ctx.anios)))
reemplazar_particion(contexto_m, G("fct_contexto_mensual"), "anio", ctx.anios,
                     comentario="Contexto externo mensual: serie × dominio × mes (BCRP, MINEM, MIDAGRI); Callao sumado a Lima")

# Anual según la regla de cada serie.
m_full = spark.table(G("fct_contexto_mensual")).join(dim_serie.select("id_serie", "regla_anual"), "id_serie")
ultimo_con_dato = Window.partitionBy("id_serie", "id_geo", "anio").orderBy(F.desc(F.when(F.col("valor").isNotNull(), F.col("fecha"))))
anual = (m_full.withColumn("_ult", F.first("valor").over(ultimo_con_dato))
         .groupBy("id_serie", "id_geo", "anio", "regla_anual")
         .agg(F.count("valor").alias("n_meses"), F.max(F.when(F.col("valor").isNotNull(), F.col("mes"))).alias("mes_max"),
              F.avg("valor").alias("_prom"), F.sum("valor").alias("_suma"), F.first("_ult").alias("_cierre"))
         .withColumn("valor", F.when(F.col("regla_anual") == "promedio", F.col("_prom"))
                     .when(F.col("regla_anual") == "suma", F.col("_suma")).otherwise(F.col("_cierre")))
         .withColumn("es_parcial", F.col("n_meses") < 12)
         .drop("_prom", "_suma", "_cierre"))
previo = anual.select("id_serie", "id_geo", (F.col("anio") + 1).alias("anio"), F.col("valor").alias("valor_anterior"))
anual = (anual.join(previo, ["id_serie", "id_geo", "anio"], "left")
         .withColumn("variacion_anual_pct", (F.col("valor") / F.col("valor_anterior") - 1) * 100))
reemplazar_tabla(anual, G("fct_contexto_anual"), "Contexto externo anual por serie y dominio, con n_meses, parcialidad y variación %")
registrar_paso(spark, T_BITACORA, ctx.run_id, "03_gold.contexto", "contexto mensual y anual", anual.count())
spark.sql(f"""SELECT id_serie, anio, COUNT(*) AS dominios, MIN(n_meses) AS min_meses, MAX(n_meses) AS max_meses,
                     ROUND(MAX(CASE WHEN id_geo = 'PE' THEN valor END), 2) AS valor_nacional
              FROM {G('fct_contexto_anual')} GROUP BY id_serie, anio ORDER BY id_serie, anio""").show(40, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Marts que responden las preguntas de negocio
# MAGIC | Mart | Pregunta |
# MAGIC |---|---|
# MAGIC | `mart_ranking_informalidad` | ¿Qué departamentos tienen mayor informalidad laboral y cuáles subieron o bajaron en el ranking entre 2024 y 2025? |
# MAGIC | `mart_brecha_genero` | ¿Dónde es mayor la brecha entre hombres y mujeres en actividad, ocupación e informalidad? |
# MAGIC | `mart_contexto_departamental` | ¿La informalidad se asocia con la formalización previsional (SPP), el crédito, el agro o la minería del departamento? |

# COMMAND ----------

fct = spark.table(G("fct_empleo_departamental"))
geo = spark.table(G("dim_geografia")).select("id_geo", "dominio", "orden", "unidad_mapa", "publicado")

ranking_inf = (fct.where("id_indicador = 'TASA_INFORMALIDAD' AND id_desagregacion = 'total' AND es_unidad_mapa")
               .join(geo, "id_geo")
               .select("anio", "id_geo", "dominio", F.col("valor").alias("tasa_informalidad"), "cv", "confiabilidad",
                       "marca", "puesto", "puesto_anterior", "cambio_puesto",
                       F.col("variacion_anual").alias("variacion_anual_pp"), "ic_inferior", "ic_superior", "n_muestra"))
reemplazar_tabla(ranking_inf, G("mart_ranking_informalidad"), "Ranking de los 24 departamentos por tasa de empleo informal")

sexo = (fct.where("id_desagregacion = 'sexo' AND id_indicador IN ('TASA_ACTIVIDAD', 'TASA_OCUPACION', 'TASA_INFORMALIDAD')")
        .where("es_unidad_mapa OR id_geo = 'PE'"))
h = sexo.where("codigo_categoria = '1'").select("anio", "id_geo", "id_indicador", F.col("valor").alias("valor_hombres"),
                                                 F.col("ee").alias("ee_h"), F.col("publicable").alias("pub_h"))
m = sexo.where("codigo_categoria = '2'").select("anio", "id_geo", "id_indicador", F.col("valor").alias("valor_mujeres"),
                                                 F.col("ee").alias("ee_m"), F.col("publicable").alias("pub_m"))
brecha = (h.join(m, ["anio", "id_geo", "id_indicador"]).join(geo, "id_geo")
          .withColumn("ambos_publicables", F.col("pub_h") & F.col("pub_m"))
          .withColumn("brecha_pp", F.when(F.col("ambos_publicables"), F.col("valor_mujeres") - F.col("valor_hombres")))
          .withColumn("ee_brecha_aprox", F.sqrt(F.col("ee_h") ** 2 + F.col("ee_m") ** 2))
          .withColumn("brecha_significativa_aprox", F.abs(F.col("brecha_pp")) > 1.959964 * F.col("ee_brecha_aprox"))
          .select("anio", "id_geo", "dominio", "id_indicador", "valor_hombres", "valor_mujeres", "brecha_pp",
                  "ee_brecha_aprox", "brecha_significativa_aprox", "ambos_publicables"))
reemplazar_tabla(brecha, G("mart_brecha_genero"),
                 "Brecha mujeres − hombres (pp) en actividad, ocupación e informalidad; significancia aproximada (independencia)")


def de_fct(indicador, columna, alias, desag="total", cat="0"):
    return (fct.where(f"id_indicador = '{indicador}' AND id_desagregacion = '{desag}' AND codigo_categoria = '{cat}'")
            .select("anio", "id_geo", F.col(columna).alias(alias)))


def de_contexto(id_serie, alias):
    return (spark.table(G("fct_contexto_anual")).where(f"id_serie = '{id_serie}'")
            .select("anio", "id_geo", F.col("valor").alias(alias)))


contexto = (geo.where("unidad_mapa OR id_geo = 'PE'").select("id_geo", "dominio")
            .crossJoin(spark.table(G("dim_anio")).select("anio"))
            .join(de_fct("PET", "valor", "pet"), ["anio", "id_geo"], "left")
            .join(de_fct("PEA", "valor", "pea"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_OCUPACION", "numerador", "ocupados"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_INFORMALIDAD", "numerador", "ocupados_informales"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_ACTIVIDAD", "valor", "tasa_actividad"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_INFORMALIDAD", "valor", "tasa_informalidad"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_INFORMALIDAD", "marca", "marca_informalidad"), ["anio", "id_geo"], "left")
            .join(de_fct("TASA_INFORMALIDAD", "denominador", "ocupados_agro_pesca_mineria", "rama", "5"), ["anio", "id_geo"], "left")
            .join(de_contexto("BCRP_SPP_AFILIADOS", "afiliados_spp"), ["anio", "id_geo"], "left")
            .join(de_contexto("BCRP_CREDITO_DIRECTO", "credito_mill_soles"), ["anio", "id_geo"], "left")
            .join(de_contexto("BCRP_DEPOSITOS", "depositos_mill_soles"), ["anio", "id_geo"], "left")
            .join(de_contexto("MINEM_EMPLEO_MINERO", "empleo_minero"), ["anio", "id_geo"], "left")
            .join(de_contexto("MIDAGRI_VBP", "vbp_mill_soles"), ["anio", "id_geo"], "left")
            .withColumn("afiliados_spp_por_100_ocupados", F.col("afiliados_spp") / F.col("ocupados") * 100)
            .withColumn("credito_por_ocupado_soles", F.col("credito_mill_soles") * 1e6 / F.col("ocupados"))
            .withColumn("vbp_por_ocupado_agro_soles", F.col("vbp_mill_soles") * 1e6 / F.col("ocupados_agro_pesca_mineria"))
            .withColumn("empleo_minero_por_100_ocupados_app", F.col("empleo_minero") / F.col("ocupados_agro_pesca_mineria") * 100))
reemplazar_tabla(contexto, G("mart_contexto_departamental"),
                 "EPEN cruzada con BCRP (SPP, crédito, depósitos), MINEM (empleo minero) y MIDAGRI (VBP) por departamento y año")

for t in ["mart_ranking_informalidad", "mart_brecha_genero", "mart_contexto_departamental"]:
    print(f"{t:32} {spark.table(G(t)).count():>6} filas")
registrar_paso(spark, T_BITACORA, ctx.run_id, "03_gold.marts", "marts de preguntas de negocio", ranking_inf.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Vigencia (una fila: la «cédula» del dato para el tablero)

# COMMAND ----------

corte = spark.sql(f"SELECT MAX(ingestado_en) FROM {ctx.t('control', 'archivos_ingeridos')} WHERE estado = 'OK'").collect()[0][0]
origen_bcrp = spark.sql(f"SELECT concat_ws(',', collect_set(origen)) FROM {ctx.t('bronze', 'bcrp_raw')}").collect()[0][0]
vigencia = spark.createDataFrame([(
    corte, datetime.now(timezone.utc).replace(tzinfo=None), ctx.run_id, f"{min(ctx.anios)}–{max(ctx.anios)}",
    "INEI – Encuesta Permanente de Empleo Nacional (EPEN), microdatos anuales por departamento; BCRP (BCRPData); "
    "MINEM (Boletín Estadístico Minero); MIDAGRI (VBP agropecuario).",
    "Población de 14 y más años con factor anual (OCUP300 1–4).",
    "Celdas con menos de 30 casos o CV mayor que 30 % no se publican (—); CV mayor que 15 %: referencial (†). "
    "Lima incluye la Provincia Constitucional del Callao. Primaria 1/: incluye sin nivel, educación inicial y básica especial.",
    origen_bcrp)],
    "fecha_corte TIMESTAMP, generado_en TIMESTAMP, run_id STRING, periodo STRING, fuente STRING, universo STRING, "
    "nota_precision STRING, origen_bcrp STRING")
reemplazar_tabla(vigencia, G("dim_vigencia"), "Metadatos de la publicación: corte, generación, fuentes y notas")
vigencia.show(truncate=60, vertical=True)
