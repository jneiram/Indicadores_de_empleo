# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Despliegue del Workflow (Job) `indicadores_empleo_pipeline`
# MAGIC
# MAGIC Crea o actualiza, desde el propio workspace, el Job que orquesta el pipeline:
# MAGIC
# MAGIC ```
# MAGIC 00_setup ─▶ 01_bronze_ingesta ─▶ 02_silver_limpieza ─▶ 03_gold_modelo ─▶ 04_calidad_datos ─▶ 05_capa_bi
# MAGIC ```
# MAGIC
# MAGIC - **Cómputo:** serverless (el único de Free Edition; no se declara clúster).
# MAGIC - **Parámetros del Job** (llegan a cada notebook como widgets): `catalog`, `anios`, `modo_origen`, `bcrp_inicio`,
# MAGIC   `bcrp_fin` y `run_id` (= `{{job.run_id}}`). **Backfill:** «Run now with different parameters», p. ej. `anios=2024`.
# MAGIC - **Reintentos:** 3 en la ingesta (la API puede fallar), 1 en el resto; espera de 2 minutos entre intentos.
# MAGIC - **Programación:** mensual, el día 20 a las 07:00 (hora de Lima): el BCRP actualiza sus series regionales con
# MAGIC   rezago mensual y la EPEN anual se publica una vez al año (la ingesta incremental la detecta por su huella).
# MAGIC - **Alertas:** correo al usuario que despliega si alguna tarea falla (incluida la suite de calidad).
# MAGIC
# MAGIC La alternativa por línea de comandos es el bundle `databricks.yml` del repositorio (`databricks bundle deploy`).
# MAGIC La autenticación la da el propio notebook: **no hay tokens en el código**.

# COMMAND ----------

dbutils.widgets.dropdown("ejecutar_ahora", "no", ["no", "si"], "Ejecutar el Job al terminar")  # noqa: F821
dbutils.widgets.dropdown("programacion", "activa", ["activa", "pausada"], "Programación mensual")  # noqa: F821
dbutils.widgets.text("catalog", "indicadores_empleo", "Catálogo")  # noqa: F821

# COMMAND ----------

import re
from datetime import timedelta
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

NOMBRE_JOB = "indicadores_empleo_pipeline"
CATALOGO = dbutils.widgets.get("catalog").strip() or "indicadores_empleo"  # noqa: F821
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", CATALOGO):
    raise ValueError(f"Catálogo inválido: {CATALOGO!r}")

w = WorkspaceClient()  # autenticación del contexto del notebook
yo = w.current_user.me().user_name
ruta_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
RAIZ_WS = str(Path(ruta_notebook).parent.parent)  # .../Indicadores_de_empleo
print("usuario:", yo)
print("raíz del repositorio en el workspace:", RAIZ_WS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Actualizar la carpeta Git (pull de `main`), si el notebook corre dentro de una

# COMMAND ----------

try:
    repos = [r for r in w.repos.list(path_prefix=RAIZ_WS) if r.path and r.path.rstrip("/") == RAIZ_WS.rstrip("/")]
    if repos:
        w.repos.update(repos[0].id, branch="main")
        print(f"carpeta Git actualizada a main: {repos[0].url}")
    else:
        print("el notebook no está en una carpeta Git: se usan los archivos tal como están")
except Exception as error:  # no es crítico para desplegar
    print(f"aviso: no se pudo actualizar la carpeta Git ({error})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Definición del Job

# COMMAND ----------

PASOS = [
    ("00_setup", None, 1),
    ("01_bronze_ingesta", "00_setup", 3),
    ("02_silver_limpieza", "01_bronze_ingesta", 1),
    ("03_gold_modelo", "02_silver_limpieza", 1),
    ("04_calidad_datos", "03_gold_modelo", 1),
    ("05_capa_bi", "04_calidad_datos", 1),
]
tareas = [
    jobs.Task(
        task_key=clave,
        description=f"Notebook notebooks/{clave}",
        depends_on=[jobs.TaskDependency(task_key=previa)] if previa else None,
        notebook_task=jobs.NotebookTask(notebook_path=f"{RAIZ_WS}/notebooks/{clave}", source=jobs.Source.WORKSPACE),
        max_retries=reintentos,
        min_retry_interval_millis=120_000,
        retry_on_timeout=True,
        timeout_seconds=3600,
    )
    for clave, previa, reintentos in PASOS
]
parametros = [
    jobs.JobParameterDefinition(name="catalog", default=CATALOGO),
    jobs.JobParameterDefinition(name="anios", default="2024,2025"),
    jobs.JobParameterDefinition(name="modo_origen", default="auto"),
    jobs.JobParameterDefinition(name="bcrp_inicio", default="2024-1"),
    jobs.JobParameterDefinition(name="bcrp_fin", default="2025-12"),
    jobs.JobParameterDefinition(name="run_id", default="{{job.run_id}}"),
]
pausa = jobs.PauseStatus.UNPAUSED if dbutils.widgets.get("programacion") == "activa" else jobs.PauseStatus.PAUSED  # noqa: F821
configuracion = dict(
    name=NOMBRE_JOB,
    description="ETL Indicadores de empleo por departamento: EPEN-INEI 2024-2025 + BCRP + MINEM + MIDAGRI "
                "(bronze → silver → gold → calidad → BI).",
    tasks=tareas,
    parameters=parametros,
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 7 20 * ?", timezone_id="America/Lima", pause_status=pausa),
    email_notifications=jobs.JobEmailNotifications(on_failure=[yo]),
    max_concurrent_runs=1,
    queue=jobs.QueueSettings(enabled=True),
    timeout_seconds=4 * 3600,
    tags={"proyecto": "indicadores_de_empleo", "capa": "medallion"},
)

existentes = list(w.jobs.list(name=NOMBRE_JOB))
if existentes:
    job_id = existentes[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**configuracion))
    print(f"Job actualizado: {job_id}")
else:
    job_id = w.jobs.create(**configuracion).job_id
    print(f"Job creado: {job_id}")
print(f"{w.config.host.rstrip('/')}/jobs/{job_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Ejecución opcional (`ejecutar_ahora = si`)

# COMMAND ----------

if dbutils.widgets.get("ejecutar_ahora") == "si":  # noqa: F821
    espera = w.jobs.run_now(job_id=job_id)
    print(f"ejecución lanzada: {w.config.host.rstrip('/')}/jobs/{job_id}/runs/{espera.run_id}")
    ejecucion = espera.result(timeout=timedelta(minutes=90))  # espera a que termine
    print("estado:", ejecucion.state.result_state, "·", ejecucion.state.state_message)
    for tarea in ejecucion.tasks or []:
        print(f"  {tarea.task_key:22} {tarea.state.result_state}")
else:
    print("Job desplegado sin ejecutar. Para correrlo: Workflows → indicadores_empleo_pipeline → Run now.")
