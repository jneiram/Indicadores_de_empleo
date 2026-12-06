# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Capa BI: vistas en español, exportación para Power BI y respuestas a las preguntas
# MAGIC
# MAGIC La capa `bi` es el **contrato de consumo**: Power BI (o cualquier herramienta) lee solo estas vistas, nunca gold
# MAGIC directamente. Si gold cambia por dentro, el contrato se mantiene.
# MAGIC
# MAGIC - **Vistas `bi.vw_*`**: nombres de columnas en español, claves de las dimensiones y textos listos para mostrar.
# MAGIC - **Exportación CSV** a `/Volumes/<catálogo>/bi/exports/`: es lo que carga el `.pbix` (Power BI Desktop puede conectarse
# MAGIC   también por el conector de Databricks al SQL Warehouse; el CSV es el plan B sin conexión).
# MAGIC - **Preguntas de negocio** (`sql/preguntas_negocio.sql`): cada una es una consulta sencilla sobre estas vistas.

# COMMAND ----------

import re
import sys
from pathlib import Path

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from indicadores_empleo.entorno import Contexto  # noqa: E402
from indicadores_empleo.utilidades import registrar_paso  # noqa: E402

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821
print(ctx.resumen())
C = ctx.catalogo

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Vistas

# COMMAND ----------

VISTAS = {
    "vw_dim_departamento": f"""
        SELECT id_geo AS departamento_id, ccdd, dominio AS departamento, nivel, orden AS departamento_orden,
               publicado, unidad_mapa AS es_unidad_mapa, nombre_mapa, ubicacion_mapa, nota
        FROM {C}.gold.dim_geografia""",
    "vw_dim_indicador": f"""
        SELECT id_indicador AS indicador_id, indicador, indicador_corto, tipo AS indicador_tipo,
               unidad AS indicador_unidad, orden AS indicador_orden, definicion
        FROM {C}.gold.dim_indicador""",
    "vw_dim_desagregacion": f"""
        SELECT id_desagregacion AS desagregacion_id, desagregacion, orden AS desagregacion_orden, solo_ocupados, nota
        FROM {C}.gold.dim_desagregacion""",
    "vw_dim_categoria": f"""
        SELECT clave_categoria, id_desagregacion AS desagregacion_id, desagregacion, orden_desagregacion,
               codigo_categoria AS categoria_codigo, categoria, orden_categoria AS categoria_orden, orden_global
        FROM {C}.gold.dim_categoria""",
    "vw_dim_anio": f"SELECT anio, etiqueta, es_completo FROM {C}.gold.dim_anio",
    "vw_dim_mes": f"SELECT fecha, anio, mes, nombre_mes, etiqueta FROM {C}.gold.dim_mes",
    "vw_dim_serie_externa": f"""
        SELECT id_serie AS serie_id, fuente, familia, serie, unidad, frecuencia, regla_anual, codigo_api, ambito,
               descripcion, cita
        FROM {C}.gold.dim_serie_externa""",
    "vw_vigencia": f"SELECT * FROM {C}.gold.dim_vigencia",
    # Hecho delgado para el modelo estrella de Power BI (solo claves y medidas).
    "vw_fct_empleo": f"""
        SELECT anio, id_geo AS departamento_id, id_indicador AS indicador_id, clave_categoria,
               valor, numerador, denominador, n_muestra, n_upm, ee, cv, ic_inferior, ic_superior,
               confiabilidad, publicable, marca, valor_anterior, variacion_anual, unidad_variacion,
               es_unidad_mapa, puesto, puesto_anterior, cambio_puesto
        FROM {C}.gold.fct_empleo_departamental""",
    # Vista ancha para preguntas en SQL (ya unida a sus dimensiones).
    "vw_empleo_departamental": f"""
        SELECT f.anio, g.id_geo AS departamento_id, g.dominio AS departamento, g.nivel, g.orden AS departamento_orden,
               f.es_unidad_mapa, g.publicado,
               i.id_indicador AS indicador_id, i.indicador, i.tipo AS indicador_tipo, i.unidad AS indicador_unidad,
               i.orden AS indicador_orden,
               c.id_desagregacion AS desagregacion_id, c.desagregacion, c.clave_categoria,
               c.codigo_categoria AS categoria_codigo, c.categoria, c.orden_global AS categoria_orden,
               f.valor, f.numerador, f.denominador, f.n_muestra, f.n_upm, f.ee, f.cv, f.ic_inferior, f.ic_superior,
               f.confiabilidad, f.publicable, f.marca, f.valor_anterior, f.variacion_anual, f.unidad_variacion,
               f.puesto, f.puesto_anterior, f.cambio_puesto
        FROM {C}.gold.fct_empleo_departamental f
        JOIN {C}.gold.dim_geografia g ON f.id_geo = g.id_geo
        JOIN {C}.gold.dim_indicador i ON f.id_indicador = i.id_indicador
        JOIN {C}.gold.dim_categoria c ON f.clave_categoria = c.clave_categoria""",
    "vw_ranking_informalidad": f"""
        SELECT anio, id_geo AS departamento_id, dominio AS departamento, tasa_informalidad, cv, confiabilidad, marca,
               puesto, puesto_anterior, cambio_puesto, variacion_anual_pp, ic_inferior, ic_superior, n_muestra
        FROM {C}.gold.mart_ranking_informalidad""",
    "vw_brecha_genero": f"""
        SELECT b.anio, b.id_geo AS departamento_id, b.dominio AS departamento, b.id_indicador AS indicador_id,
               i.indicador, b.valor_hombres AS tasa_hombres, b.valor_mujeres AS tasa_mujeres, b.brecha_pp,
               b.ee_brecha_aprox, b.brecha_significativa_aprox, b.ambos_publicables
        FROM {C}.gold.mart_brecha_genero b JOIN {C}.gold.dim_indicador i USING (id_indicador)""",
    "vw_contexto_departamental": f"""
        SELECT anio, id_geo AS departamento_id, dominio AS departamento, pet, pea, ocupados, ocupados_informales,
               tasa_actividad, tasa_informalidad, marca_informalidad, ocupados_agro_pesca_mineria,
               afiliados_spp, credito_mill_soles, depositos_mill_soles, empleo_minero, vbp_mill_soles,
               afiliados_spp_por_100_ocupados, credito_por_ocupado_soles, vbp_por_ocupado_agro_soles,
               empleo_minero_por_100_ocupados_app
        FROM {C}.gold.mart_contexto_departamental""",
    "vw_contexto_anual": f"""
        SELECT a.anio, a.id_geo AS departamento_id, a.id_serie AS serie_id, s.fuente, s.serie, s.unidad, s.regla_anual,
               s.ambito, a.valor, a.n_meses, a.mes_max, a.es_parcial, a.valor_anterior, a.variacion_anual_pct
        FROM {C}.gold.fct_contexto_anual a JOIN {C}.gold.dim_serie_externa s USING (id_serie)""",
    "vw_contexto_mensual": f"""
        SELECT fecha, anio, mes, id_geo AS departamento_id, id_serie AS serie_id, valor
        FROM {C}.gold.fct_contexto_mensual""",
    "vw_calidad_ultima_ejecucion": f"""
        SELECT test, tabla, tipo, severidad, estado, filas_fallidas, detalle, ejecutado_en, run_id
        FROM {C}.control.bitacora_calidad
        WHERE run_id = (SELECT max_by(run_id, ejecutado_en) FROM {C}.control.bitacora_calidad)""",
}

for nombre, sql in VISTAS.items():
    spark.sql(f"CREATE OR REPLACE VIEW {C}.bi.{nombre} AS {sql}")
    print(f"vista {C}.bi.{nombre}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Exportación CSV para Power BI
# MAGIC Un archivo por tabla del modelo (UTF-8, punto decimal, sin índice). Son tablas pequeñas: se escriben desde el driver con
# MAGIC pandas para obtener **un solo archivo limpio** por tabla (Spark escribiría una carpeta con `part-*.csv`).

# COMMAND ----------

EXPORTAR = {
    "empleo": "vw_fct_empleo",
    "dim_departamento": "vw_dim_departamento",
    "dim_indicador": "vw_dim_indicador",
    "dim_desagregacion": "vw_dim_desagregacion",
    "dim_categoria": "vw_dim_categoria",
    "dim_anio": "vw_dim_anio",
    "dim_mes": "vw_dim_mes",
    "dim_serie_externa": "vw_dim_serie_externa",
    "vigencia": "vw_vigencia",
    "contexto_anual": "vw_contexto_anual",
    "contexto_mensual": "vw_contexto_mensual",
    "contexto_departamental": "vw_contexto_departamental",
    "brecha_genero": "vw_brecha_genero",
    "calidad": "vw_calidad_ultima_ejecucion",
}
ctx.exports.mkdir(parents=True, exist_ok=True)
total = 0
for archivo, vista in EXPORTAR.items():
    pdf = spark.table(f"{C}.bi.{vista}").toPandas()
    pdf.to_csv(ctx.exports / f"{archivo}.csv", index=False, encoding="utf-8")
    total += len(pdf)
    print(f"{archivo + '.csv':28} {len(pdf):>7,} filas")
registrar_paso(spark, ctx.t("control", "bitacora_ejecuciones"), ctx.run_id, "05_bi.exportar",
               f"{len(EXPORTAR)} CSV en {ctx.exports}", total)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Preguntas de negocio
# MAGIC Se ejecutan tal cual están en `sql/preguntas_negocio.sql`.

# COMMAND ----------

texto = (RAIZ / "sql" / "preguntas_negocio.sql").read_text(encoding="utf-8").replace("${catalogo}", C)
for bloque in [b.strip() for b in texto.split(";") if b.strip()]:
    titulo = " ".join(re.findall(r"^-- (P\d+b?\..*)$", bloque, flags=re.MULTILINE)) or "consulta"
    consulta = "\n".join(linea for linea in bloque.splitlines() if not linea.strip().startswith("--"))
    if not consulta.strip():
        continue
    print(f"\n{titulo}")
    spark.sql(consulta).show(30, truncate=False)
