# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingesta de las cuatro fuentes
# MAGIC
# MAGIC | Fuente | Qué llega | Cómo se ingiere | Tabla bronze |
# MAGIC |---|---|---|---|
# MAGIC | **EPEN (INEI)** | un `.zip` por año con el CSV de microdatos (persona-mes) | aterriza en el volumen → huella SHA-256 → si es nueva, se descomprime y se carga **todo como texto** | `bronze.epen_microdatos` (partición `_anio`) |
# MAGIC | **API BCRP** | JSON por familia de series | API con reintentos; si no hay salida a internet, **respaldo** versionado en el repo | `bronze.bcrp_raw` (MERGE por hash de fila) |
# MAGIC | **MINEM · BEM** | un `.xlsx` mensual (Tabla 10: empleo minero por departamento y sexo) | aterriza → huella → se lee la Tabla 10 tal cual | `bronze.minem_bem_empleo` |
# MAGIC | **MIDAGRI · VBP** | `DATA_VBP.xlsx` (valor bruto de la producción agropecuaria) | aterriza → huella → se leen los años del proyecto | `bronze.midagri_vbp` (partición `_anio`) |
# MAGIC
# MAGIC **Reglas de bronze:** no se corrige nada (todo queda como texto, como llegó), se agregan columnas de linaje
# MAGIC (`_archivo`, `_sha256`, `_ingestado_en`, `_run_id`) y cada escritura es **idempotente**: reprocesar reemplaza
# MAGIC la partición del año o del archivo, nunca duplica. La memoria de qué ya se cargó vive en `control.archivos_ingeridos`.

# COMMAND ----------

import json
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

RAIZ = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "indicadores_empleo").is_dir())
sys.path.insert(0, str(RAIZ / "src"))

from pyspark.sql import functions as F  # noqa: E402

from indicadores_empleo import bcrp  # noqa: E402
from indicadores_empleo.entorno import Contexto  # noqa: E402
from indicadores_empleo.utilidades import (  # noqa: E402
    archivo_ya_ingerido, aterrizar, registrar_archivo, registrar_paso, reemplazar_particion, sha256_archivo,
)

ctx = Contexto.crear(dbutils, RAIZ)  # noqa: F821
print(ctx.resumen())

T_CONTROL = ctx.t("control", "archivos_ingeridos")
T_BITACORA = ctx.t("control", "bitacora_ejecuciones")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. EPEN: microdatos anuales por departamento
# MAGIC El `.zip` del año es el archivo publicado por el INEI (en el repo, `source/`). El flujo por año es:
# MAGIC 1. **Aterrizar** el zip en `/Volumes/<catálogo>/bronze/landing/epen/` (simula la llegada del archivo).
# MAGIC 2. Calcular su **SHA-256**. Si `control.archivos_ingeridos` ya tiene ese archivo con esa huella y el año
# MAGIC    está en bronze → **no se vuelve a cargar** (ingesta incremental).
# MAGIC 3. Si es nuevo o cambió: descomprimir, leer el CSV **sin inferir tipos** (códigos como `"01"` o
# MAGIC    `"0000902"` perderían sus ceros) y validar el **contrato** (`config/epen_contrato.json`): las 132
# MAGIC    columnas esperadas, un mínimo de filas y que la columna `ANIO` coincida con el año del archivo.
# MAGIC 4. Escribir con `replaceWhere _anio = <año>`: reprocesar 2025 no toca 2024.

# COMMAND ----------

contrato = json.loads((RAIZ / "config" / "epen_contrato.json").read_text(encoding="utf-8"))
T_EPEN = ctx.t("bronze", "epen_microdatos")


def anio_en_bronze(tabla: str, columna: str, anio: int) -> bool:
    return spark.catalog.tableExists(tabla) and bool(
        spark.sql(f"SELECT 1 FROM {tabla} WHERE {columna} = {anio} LIMIT 1").collect())


def validar_contrato_epen(df, anio: int) -> int:
    faltan = [c for c in contrato["columnas"] if c not in df.columns]
    sobran = [c for c in df.columns if c not in contrato["columnas"]]
    if faltan:
        raise ValueError(f"EPEN {anio}: faltan columnas del contrato {faltan[:10]}")
    if sobran:
        print(f"  aviso: columnas nuevas no usadas {sobran[:10]} (se conservan en bronze)")
    filas = df.count()
    if filas < contrato["filas_minimas"]:
        raise ValueError(f"EPEN {anio}: {filas:,} filas < mínimo {contrato['filas_minimas']:,}")
    anios = sorted(r[0] for r in df.select("ANIO").distinct().collect())
    if anios != [str(anio)]:
        raise ValueError(f"EPEN {anio}: la columna ANIO trae {anios}")
    return filas


for anio in ctx.anios:
    origen = RAIZ / "source" / f"EPEN_{anio}_BD_Publicacion_Dpto.zip"
    if not origen.exists():
        raise FileNotFoundError(f"No está el archivo de la EPEN {anio}: {origen}")
    zip_landing = aterrizar(origen, ctx.landing / "epen")
    huella = sha256_archivo(zip_landing)
    if archivo_ya_ingerido(spark, T_CONTROL, "epen", zip_landing.name, huella) and anio_en_bronze(T_EPEN, "_anio", anio):
        print(f"EPEN {anio}: sin cambios (sha256 {huella[:12]}…), no se vuelve a cargar")
        continue
    try:
        carpeta = ctx.landing / "epen" / "extraido" / str(anio)
        carpeta.mkdir(parents=True, exist_ok=True)
        csv_destino = carpeta / f"epen_{anio}.csv"
        with zipfile.ZipFile(zip_landing) as z:
            csvs = [n for n in z.namelist() if n.lower().endswith(".csv")]
            if len(csvs) != 1:
                raise ValueError(f"El zip debe traer exactamente un CSV y trae {csvs}")
            with z.open(csvs[0]) as fuente, open(csv_destino, "wb") as destino:
                shutil.copyfileobj(fuente, destino, 16 << 20)

        crudo = (spark.read.option("header", True).option("inferSchema", False)
                 .option("encoding", "UTF-8").option("mode", "FAILFAST").csv(str(csv_destino)))
        filas = validar_contrato_epen(crudo, anio)
        bronze = (crudo
                  .withColumn("_anio", F.lit(anio))
                  .withColumn("_archivo", F.lit(zip_landing.name))
                  .withColumn("_sha256", F.lit(huella))
                  .withColumn("_ingestado_en", F.current_timestamp())
                  .withColumn("_run_id", F.lit(ctx.run_id)))
        reemplazar_particion(bronze, T_EPEN, "_anio", [anio],
                             comentario="EPEN-INEI: microdatos persona-mes tal como se publicaron (todo texto)")
        registrar_archivo(spark, T_CONTROL, "epen", zip_landing.name, huella, anio, filas, "OK", "", ctx.run_id)
        registrar_paso(spark, T_BITACORA, ctx.run_id, "01_bronze.epen", f"EPEN {anio} cargada", filas)
    except Exception as error:
        registrar_archivo(spark, T_CONTROL, "epen", zip_landing.name, huella, anio, 0, "ERROR", str(error), ctx.run_id)
        raise

spark.sql(f"SELECT _anio, COUNT(*) AS filas, COUNT(DISTINCT MES) AS meses FROM {T_EPEN} GROUP BY _anio ORDER BY _anio").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. API del BCRP (BCRPData, sin key)
# MAGIC - Tres **familias regionales** por departamento (una llamada cada una, 26 series): afiliados activos al SPP,
# MAGIC   crédito directo y depósitos. Cinco **series nacionales** de contexto (inflación, tasa de referencia,
# MAGIC   tipo de cambio, PBI y puestos de trabajo formales).
# MAGIC - La API **no respeta el orden de las series pedidas**: cada columna se identifica por el sufijo de
# MAGIC   departamento de su nombre (`bcrp.a_filas`). Un `HTTP 200` con `periods: []` es un error de contrato.
# MAGIC - `modo_origen`: `api` (solo API), `respaldo` (solo el JSON versionado en `data/respaldo/bcrp/`) o
# MAGIC   `auto` (API y, si falla, respaldo). El cómputo serverless de Free Edition puede no tener salida a internet;
# MAGIC   con `auto` el pipeline no se cae y queda registrado de dónde vino cada dato (`origen`).
# MAGIC - Cada respuesta se guarda **intacta** en `landing/bcrp/` y se aplana a `bronze.bcrp_raw` con un `MERGE`
# MAGIC   por `row_hash`: un periodo nuevo se inserta, uno revisado por el BCRP se actualiza, uno igual no se toca.

# COMMAND ----------

T_BCRP = ctx.t("bronze", "bcrp_raw")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_BCRP} (
    grupo STRING, familia STRING, serie_codigo STRING, serie_nombre STRING, ccdd STRING,
    periodo_crudo STRING, valor_crudo STRING, url STRING, extraido_en STRING, payload_sha256 STRING,
    origen STRING, row_hash STRING, _ingestado_en TIMESTAMP, _run_id STRING
) COMMENT 'BCRP: una fila por serie y periodo, valores como texto tal como los devolvió la API'
""")


def obtener_grupo(grupo: dict) -> tuple[dict, str]:
    if ctx.modo_origen in ("api", "auto"):
        try:
            respuesta = bcrp.consultar(grupo["codigos"], ctx.bcrp_inicio, ctx.bcrp_fin)
            return bcrp.sobre(grupo["grupo"], respuesta), "api"
        except Exception as error:  # red, HTTP o contrato
            if ctx.modo_origen == "api":
                raise
            print(f"  {grupo['grupo']}: API no disponible ({type(error).__name__}: {str(error)[:120]}); uso el respaldo")
    respaldo = RAIZ / "data" / "respaldo" / "bcrp" / f"{grupo['grupo']}.json"
    sobre = json.loads(respaldo.read_text(encoding="utf-8"))
    bcrp.validar_contrato(sobre["payload"], tuple(sobre["codigos"]))
    return sobre, "respaldo"


filas_bcrp, origenes = [], {}
for grupo in bcrp.grupos_de_config(ctx.config["bcrp"]):
    sobre, origen = obtener_grupo(grupo)
    origenes[grupo["grupo"]] = origen
    # Copia intacta del JSON en el volumen (una por versión del contenido).
    carpeta = ctx.landing / "bcrp" / grupo["grupo"]
    carpeta.mkdir(parents=True, exist_ok=True)
    if not list(carpeta.glob(f"*_{sobre['sha256'][:12]}.json")):
        marca = sobre["extraido_en"].replace(":", "").replace("-", "")[:15]
        (carpeta / f"{marca}_{sobre['sha256'][:12]}.json").write_text(json.dumps(sobre, ensure_ascii=False), encoding="utf-8")
    for fila in bcrp.a_filas(sobre["payload"], grupo["resolver"]):
        filas_bcrp.append({
            "grupo": grupo["grupo"], "familia": grupo["familia"], **fila,
            "ccdd": grupo["ccdd_por_codigo"].get(fila["serie_codigo"]),
            "url": sobre["url"], "extraido_en": sobre["extraido_en"], "payload_sha256": sobre["sha256"],
            "origen": origen,
        })
    print(f"{grupo['grupo']:>16}: {origen:8} {len(sobre['payload']['periods'])} periodos")

esquema_bcrp = ("grupo STRING, familia STRING, serie_codigo STRING, serie_nombre STRING, periodo_crudo STRING, "
                "valor_crudo STRING, ccdd STRING, url STRING, extraido_en STRING, payload_sha256 STRING, origen STRING")
columnas = [c.split()[0] for c in esquema_bcrp.split(", ")]
nuevo = (spark.createDataFrame([tuple(f[c] for c in columnas) for f in filas_bcrp], esquema_bcrp)
         .withColumn("row_hash", F.sha2(F.concat_ws("|", "serie_codigo", "serie_nombre", "periodo_crudo",
                                                     F.coalesce("valor_crudo", F.lit("∅"))), 256))
         .withColumn("_ingestado_en", F.current_timestamp())
         .withColumn("_run_id", F.lit(ctx.run_id))
         .dropDuplicates(["grupo", "serie_nombre", "periodo_crudo"]))
nuevo.createOrReplaceTempView("bcrp_entrante")

metricas = spark.sql(f"""
MERGE INTO {T_BCRP} AS t
USING bcrp_entrante AS s
  ON t.grupo = s.grupo AND t.serie_nombre = s.serie_nombre AND t.periodo_crudo = s.periodo_crudo
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").collect()[0].asDict()
print(metricas)
registrar_paso(spark, T_BITACORA, ctx.run_id, "01_bronze.bcrp",
               f"MERGE BCRP origen={origenes} insertadas={metricas.get('num_inserted_rows')} "
               f"actualizadas={metricas.get('num_updated_rows')}", len(filas_bcrp))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fuentes externas locales (`data/externas/`)
# MAGIC Se evaluaron las carpetas de fuentes externas disponibles (comercio exterior, manufactura, comercio, construcción,
# MAGIC SUNAT, pesca, minería y agro). Se eligieron las dos que tienen **grano departamento**, cubren 2024–2025, se
# MAGIC relacionan con el empleo y no duplican al BCRP:
# MAGIC - **MINEM · Boletín Estadístico Minero, Tabla 10**: empleo directo en minería por departamento y sexo (mensual).
# MAGIC   El mes se lee de la celda F4, no del nombre del archivo. Octubre de 2025 no fue publicado en la carpeta.
# MAGIC - **MIDAGRI · VBP agropecuario** por departamento, producto y mes.
# MAGIC
# MAGIC Se leen con `openpyxl`/`pandas` (en el driver; son archivos pequeños) y se guardan como texto.

# COMMAND ----------

try:
    import openpyxl  # noqa: F401
except ImportError:  # el entorno serverless puede no traerlo
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "openpyxl==3.1.5"])

from indicadores_empleo.externas import leer_bem_tabla10, leer_vbp  # noqa: E402

T_BEM = ctx.t("bronze", "minem_bem_empleo")
esquema_bem = ("archivo STRING, sha256 STRING, anio INT, mes INT, titulo STRING, orden INT, departamento STRING, "
               "varones STRING, mujeres STRING, total STRING, total_publicado STRING")
en_bronze = ({r[0] for r in spark.sql(f"SELECT DISTINCT archivo FROM {T_BEM}").collect()}
             if spark.catalog.tableExists(T_BEM) else set())
filas_bem, archivos_bem = [], []
for origen in sorted((RAIZ / "data" / "externas" / "minem_bem").glob("*.xlsx")):
    xlsx = aterrizar(origen, ctx.landing / "externas" / "minem_bem")
    huella = sha256_archivo(xlsx)
    if xlsx.name in en_bronze and archivo_ya_ingerido(spark, T_CONTROL, "minem_bem", xlsx.name, huella):
        continue
    try:
        tabla = leer_bem_tabla10(xlsx)
    except Exception as error:
        registrar_archivo(spark, T_CONTROL, "minem_bem", xlsx.name, huella, None, 0, "ERROR", str(error), ctx.run_id)
        raise
    if tabla["anio"] not in ctx.anios:
        print(f"  {xlsx.name}: {tabla['mes']:02d}/{tabla['anio']} fuera de los años del proyecto, se omite")
        continue
    archivos_bem.append((xlsx.name, huella, tabla["anio"], len(tabla["filas"])))
    for orden, fila in enumerate(tabla["filas"], start=1):
        filas_bem.append((xlsx.name, huella, tabla["anio"], tabla["mes"], tabla["titulo"], orden, fila["departamento"],
                          fila["varones"], fila["mujeres"], fila["total"], tabla["total_publicado"]))

if filas_bem:
    df_bem = (spark.createDataFrame(filas_bem, esquema_bem)
              .withColumn("_ingestado_en", F.current_timestamp()).withColumn("_run_id", F.lit(ctx.run_id)))
    reemplazar_particion(df_bem, T_BEM, "archivo", [a[0] for a in archivos_bem], particionar=False,
                         comentario="MINEM BEM Tabla 10: empleo directo en minería por departamento y sexo, tal como se publicó")
    for nombre, huella, anio, n in archivos_bem:
        registrar_archivo(spark, T_CONTROL, "minem_bem", nombre, huella, anio, n, "OK", "", ctx.run_id)
    registrar_paso(spark, T_BITACORA, ctx.run_id, "01_bronze.minem_bem", f"{len(archivos_bem)} boletines nuevos", len(filas_bem))
else:
    print("MINEM BEM: sin archivos nuevos")

# COMMAND ----------

T_VBP = ctx.t("bronze", "midagri_vbp")
origen = RAIZ / "data" / "externas" / "midagri_vbp" / "DATA_VBP.xlsx"
xlsx = aterrizar(origen, ctx.landing / "externas" / "midagri_vbp")
huella = sha256_archivo(xlsx)
if archivo_ya_ingerido(spark, T_CONTROL, "midagri_vbp", xlsx.name, huella) and all(
        anio_en_bronze(T_VBP, "_anio", a) for a in ctx.anios):
    print(f"MIDAGRI VBP: sin cambios (sha256 {huella[:12]}…)")
else:
    try:
        pdf = leer_vbp(xlsx, ctx.anios)
        pdf = pdf.astype(object).where(pdf.notna(), None)
        df_vbp = (spark.createDataFrame(pdf, ", ".join(f"{c} STRING" for c in pdf.columns))
                  .withColumn("_anio", F.col("ANIO").cast("int"))
                  .withColumn("_archivo", F.lit(xlsx.name))
                  .withColumn("_sha256", F.lit(huella))
                  .withColumn("_ingestado_en", F.current_timestamp())
                  .withColumn("_run_id", F.lit(ctx.run_id)))
        reemplazar_particion(df_vbp, T_VBP, "_anio", ctx.anios,
                             comentario="MIDAGRI: VBP agropecuario por departamento, producto y mes (texto, años del proyecto)")
        registrar_archivo(spark, T_CONTROL, "midagri_vbp", xlsx.name, huella, None, len(pdf), "OK", "", ctx.run_id)
        registrar_paso(spark, T_BITACORA, ctx.run_id, "01_bronze.midagri_vbp", "VBP cargado", len(pdf))
    except Exception as error:
        registrar_archivo(spark, T_CONTROL, "midagri_vbp", xlsx.name, huella, None, 0, "ERROR", str(error), ctx.run_id)
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Resumen de bronze

# COMMAND ----------

for tabla in [T_EPEN, T_BCRP, T_BEM, T_VBP]:
    print(f"{tabla:55} {spark.table(tabla).count():>10,} filas")
spark.sql(f"SELECT fuente, estado, COUNT(*) AS archivos, SUM(filas) AS filas, MAX(ingestado_en) AS ultima_carga "
          f"FROM {T_CONTROL} GROUP BY fuente, estado ORDER BY fuente").show(truncate=False)
