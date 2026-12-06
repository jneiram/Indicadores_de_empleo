# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup: catálogo, esquemas, volúmenes y tablas de control
# MAGIC
# MAGIC **Indicadores de empleo por departamento (EPEN-INEI 2024–2025)** · Databricks Free Edition (serverless).
# MAGIC
# MAGIC Unity Catalog organiza todo como **catálogo → esquema → tabla/volumen**. Usamos un esquema por capa:
# MAGIC
# MAGIC ```
# MAGIC indicadores_empleo                 ← catálogo (dominio de negocio)
# MAGIC ├── bronze   datos tal cual llegaron (CSV EPEN, JSON BCRP, xlsx MINEM/MIDAGRI) + volumen landing
# MAGIC ├── silver   personas tipadas y depuradas, series limpias, cuarentena
# MAGIC ├── gold     modelo estrella: dimensiones + hechos + marts de preguntas
# MAGIC ├── bi       vistas en español (contrato con Power BI) + volumen exports
# MAGIC └── control  registro de archivos ingeridos y bitácora de tests de calidad
# MAGIC ```
# MAGIC
# MAGIC Es **idempotente**: se puede correr cuantas veces se quiera (todo es `IF NOT EXISTS`).

# COMMAND ----------

import sys
from pathlib import Path

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from indicadores_empleo.entorno import ESQUEMAS, Contexto  # noqa: E402

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821  (dbutils lo define Databricks)
print(ctx.resumen())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catálogo y esquemas
# MAGIC En Free Edition eres administrador del workspace y normalmente puedes crear catálogos. Si no,
# MAGIC pasa `catalog=workspace` como parámetro del Job y todo se crea dentro del catálogo existente.

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {ctx.catalogo} "
              "COMMENT 'Indicadores de empleo por departamento: EPEN-INEI + BCRP + MINEM + MIDAGRI'")
except Exception as error:  # permisos: seguimos con un catálogo existente
    print(f"Aviso: no se pudo crear el catálogo {ctx.catalogo}: {error}")

for esquema, descripcion in ESQUEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ctx.catalogo}.{esquema} COMMENT '{descripcion}'")
    print(f"esquema {ctx.catalogo}.{esquema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Volúmenes (archivos)
# MAGIC - `bronze.landing`: zona de aterrizaje. Aquí llegan los .zip anuales de la EPEN, los .xlsx de MINEM y
# MAGIC   MIDAGRI y se guardan, sin tocar, los JSON del BCRP. Es lo que permite **reprocesar sin volver a la fuente**.
# MAGIC - `bi.exports`: CSV de la capa BI para Power BI (plan B sin conexión).

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {ctx.catalogo}.bronze.landing "
          "COMMENT 'Archivos crudos tal cual llegaron: EPEN (.zip/.csv), BCRP (.json), MINEM y MIDAGRI (.xlsx)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ctx.catalogo}.bi.exports "
          "COMMENT 'Exportaciones CSV de la capa BI para Power BI'")
for sub in ["epen", "bcrp", "externas/minem_bem", "externas/midagri_vbp"]:
    (ctx.landing / sub).mkdir(parents=True, exist_ok=True)
print(ctx.landing, ctx.exports)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tablas de control
# MAGIC | Tabla | Para qué |
# MAGIC |---|---|
# MAGIC | `control.archivos_ingeridos` | Qué archivo (y con qué huella SHA-256) ya se cargó. Es la memoria de la ingesta incremental: un archivo con la misma huella no se vuelve a cargar. |
# MAGIC | `control.bitacora_calidad` | Resultado de cada test de calidad en cada ejecución. |
# MAGIC | `control.bitacora_ejecuciones` | Una fila por notebook y ejecución: filas leídas/escritas y estado. |

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ctx.t('control', 'archivos_ingeridos')} (
    fuente        STRING    COMMENT 'epen | minem_bem | midagri_vbp',
    archivo       STRING    COMMENT 'Nombre del archivo en el volumen landing',
    sha256        STRING    COMMENT 'Huella del contenido: identifica una versión del archivo',
    anio          INT       COMMENT 'Año de referencia del archivo (si aplica)',
    filas         BIGINT    COMMENT 'Filas cargadas a bronze',
    estado        STRING    COMMENT 'OK | ERROR',
    mensaje       STRING    COMMENT 'Detalle del error, si lo hubo',
    ingestado_en  TIMESTAMP COMMENT 'Cuándo se cargó (UTC)',
    run_id        STRING    COMMENT 'Ejecución del Job'
) COMMENT 'Registro de archivos ingeridos: memoria de la carga incremental'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ctx.t('control', 'bitacora_calidad')} (
    run_id STRING, test STRING, tabla STRING, tipo STRING, severidad STRING,
    estado STRING, filas_fallidas BIGINT, detalle STRING, ejecutado_en TIMESTAMP
) COMMENT 'Resultado de los tests de calidad por ejecución (PASA/FALLA)'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {ctx.t('control', 'bitacora_ejecuciones')} (
    run_id STRING, paso STRING, detalle STRING, filas BIGINT, estado STRING, registrado_en TIMESTAMP
) COMMENT 'Bitácora operativa del pipeline (una fila por paso relevante)'
""")

for esquema in ESQUEMAS:
    print(f"\n{ctx.catalogo}.{esquema}")
    spark.sql(f"SHOW TABLES IN {ctx.catalogo}.{esquema}").select("tableName").show(truncate=False)
