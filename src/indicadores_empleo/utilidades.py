"""Utilidades de ingesta y escritura compartidas por los notebooks (PySpark + Delta)."""

from __future__ import annotations

import hashlib
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path


def ahora_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def sha256_archivo(ruta: Path, bloque: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        while trozo := f.read(bloque):
            h.update(trozo)
    return h.hexdigest()


def aterrizar(origen: Path, carpeta_landing: Path) -> Path:
    """Copia un archivo al volumen landing si aún no está (o si cambió su contenido).

    Simula la llegada del archivo publicado por la fuente. Se usa `copyfile` (no `copy2`)
    porque los volúmenes de Unity Catalog no admiten copiar metadatos del sistema de archivos.
    """
    carpeta_landing.mkdir(parents=True, exist_ok=True)
    destino = carpeta_landing / origen.name
    if not destino.exists() or sha256_archivo(destino) != sha256_archivo(origen):
        shutil.copyfile(origen, destino)
        print(f"  aterrizado: {destino}")
    return destino


def archivo_ya_ingerido(spark, tabla_control: str, fuente: str, archivo: str, sha256: str) -> bool:
    filas = spark.sql(
        f"""SELECT 1 FROM {tabla_control}
            WHERE fuente = '{fuente}' AND archivo = '{archivo.replace("'", "''")}'
              AND sha256 = '{sha256}' AND estado = 'OK' LIMIT 1"""
    ).collect()
    return bool(filas)


def registrar_archivo(spark, tabla_control: str, fuente: str, archivo: str, sha256: str, anio,
                      filas: int, estado: str, mensaje: str, run_id: str) -> None:
    esquema = ("fuente STRING, archivo STRING, sha256 STRING, anio INT, filas BIGINT, estado STRING, "
               "mensaje STRING, ingestado_en TIMESTAMP, run_id STRING")
    df = spark.createDataFrame(
        [(fuente, archivo, sha256, None if anio is None else int(anio), int(filas), estado, mensaje[:1000],
          ahora_utc(), run_id)], esquema)
    df.write.mode("append").saveAsTable(tabla_control)


def registrar_paso(spark, tabla_bitacora: str, run_id: str, paso: str, detalle: str, filas: int = 0,
                   estado: str = "OK") -> None:
    esquema = "run_id STRING, paso STRING, detalle STRING, filas BIGINT, estado STRING, registrado_en TIMESTAMP"
    spark.createDataFrame([(run_id, paso, detalle[:1000], int(filas), estado, ahora_utc())], esquema) \
        .write.mode("append").saveAsTable(tabla_bitacora)
    print(f"[{estado}] {paso}: {detalle} ({filas:,} filas)")


def reemplazar_particion(df, tabla: str, columna: str, valores: list, particionar: bool = True,
                         comentario: str | None = None) -> None:
    """Escritura idempotente: reemplaza solo las particiones `columna IN valores`.

    Reprocesar un año reemplaza ese año y no toca los demás; correr dos veces no duplica.
    """
    spark = df.sparkSession
    escritor = df.write.format("delta").option("overwriteSchema", "false")
    if spark.catalog.tableExists(tabla):
        lista = ", ".join(f"'{v}'" if isinstance(v, str) else str(v) for v in valores)
        escritor.mode("overwrite").option("replaceWhere", f"{columna} IN ({lista})").saveAsTable(tabla)
    else:
        (escritor.partitionBy(columna) if particionar else escritor).mode("overwrite").saveAsTable(tabla)
        if comentario:
            spark.sql(f"COMMENT ON TABLE {tabla} IS '{comentario.replace(chr(39), chr(39) * 2)}'")


def reemplazar_tabla(df, tabla: str, comentario: str | None = None) -> None:
    """Sobrescritura completa (dimensiones y marts pequeños que se recalculan enteros)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla)
    if comentario:
        df.sparkSession.sql(f"COMMENT ON TABLE {tabla} IS '{comentario.replace(chr(39), chr(39) * 2)}'")


def sentencias_sql(texto: str) -> list[tuple[str, str]]:
    """Separa un archivo .sql en [(titulo, sentencia)].

    Los comentarios `--` se descartan ANTES de cortar por `;` (un `;` dentro de un comentario no parte la
    sentencia). El título es la línea `-- P<n>. ...` que precede a cada consulta («consulta» si no hay).
    """
    sentencias, titulos, lineas = [], [], []

    def cerrar():
        cuerpo = "\n".join(lineas).rstrip().rstrip(";").rstrip()
        if cuerpo:
            sentencias.append((" ".join(titulos) or "consulta", cuerpo))

    for linea in texto.splitlines():
        limpia = linea.strip()
        if limpia.startswith("--"):
            m = re.match(r"^--\s*(P\d+b?\..*)$", limpia)
            if m:
                titulos.append(m.group(1).strip())
            continue
        if limpia:
            lineas.append(linea.rstrip())
        if limpia.endswith(";"):
            cerrar()
            titulos, lineas = [], []
    cerrar()
    return sentencias
