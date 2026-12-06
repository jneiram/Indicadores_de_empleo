"""Tests de calidad de datos ejecutables dentro del pipeline (PySpark).

Cada test devuelve un `ResultadoTest`; `ejecutar_suite` los corre todos, los guarda
en una tabla de bitácora y **lanza una excepción** si alguno de severidad `error`
falla. Así el Job de Databricks se detiene (y avisa) antes de publicar la capa BI.

Son el equivalente a los tests genéricos de dbt (unique, not_null, accepted_values,
relationships) más tests de rango, consistencia y frescura propios del dominio.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass
class ResultadoTest:
    nombre: str
    tabla: str
    tipo: str
    filas_fallidas: int
    severidad: str = "error"  # error = detiene el pipeline · aviso = solo registra
    detalle: str = ""
    ejecutado_en: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def aprobado(self) -> bool:
        return self.filas_fallidas == 0

    def como_fila(self) -> tuple:
        return (
            self.nombre, self.tabla, self.tipo, self.severidad,
            "PASA" if self.aprobado else "FALLA", int(self.filas_fallidas),
            self.detalle[:500], self.ejecutado_en.replace(tzinfo=None),
        )


def _contar(spark, sql: str) -> int:
    return int(spark.sql(sql).collect()[0][0])


def not_null(spark, tabla: str, columnas: list[str], severidad="error") -> ResultadoTest:
    condicion = " OR ".join(f"{c} IS NULL" for c in columnas)
    n = _contar(spark, f"SELECT COUNT(*) FROM {tabla} WHERE {condicion}")
    return ResultadoTest(f"not_null({', '.join(columnas)})", tabla, "not_null", n, severidad)


def unique(spark, tabla: str, columnas: list[str], severidad="error") -> ResultadoTest:
    cols = ", ".join(columnas)
    n = _contar(
        spark,
        f"SELECT COUNT(*) FROM (SELECT {cols} FROM {tabla} GROUP BY {cols} HAVING COUNT(*) > 1)",
    )
    return ResultadoTest(f"unique({cols})", tabla, "unique", n, severidad)


def accepted_values(spark, tabla: str, columna: str, valores: list, severidad="error") -> ResultadoTest:
    lista = ", ".join(f"'{v}'" if isinstance(v, str) else str(v) for v in valores)
    n = _contar(spark, f"SELECT COUNT(*) FROM {tabla} WHERE {columna} NOT IN ({lista}) OR {columna} IS NULL")
    return ResultadoTest(f"accepted_values({columna})", tabla, "accepted_values", n, severidad,
                         f"valores permitidos: {lista[:300]}")


def relationships(spark, tabla: str, columna: str, tabla_ref: str, columna_ref: str,
                  severidad="error") -> ResultadoTest:
    n = _contar(
        spark,
        f"""SELECT COUNT(*) FROM {tabla} t
            LEFT ANTI JOIN {tabla_ref} r ON t.{columna} = r.{columna_ref}
            WHERE t.{columna} IS NOT NULL""",
    )
    return ResultadoTest(f"relationships({columna} -> {tabla_ref}.{columna_ref})", tabla,
                         "relationships", n, severidad)


def rango(spark, tabla: str, expresion: str, minimo: float, maximo: float, filtro: str = "TRUE",
          severidad="error") -> ResultadoTest:
    n = _contar(
        spark,
        f"SELECT COUNT(*) FROM {tabla} WHERE ({filtro}) AND NOT ({expresion} BETWEEN {minimo} AND {maximo})",
    )
    return ResultadoTest(f"rango({expresion} en [{minimo}, {maximo}])", tabla, "rango", n, severidad,
                         f"filtro: {filtro}")


def expresion(spark, nombre: str, tabla: str, sql_filas_fallidas: str, severidad="error",
              detalle: str = "") -> ResultadoTest:
    """Test libre: `sql_filas_fallidas` debe devolver UNA fila con el número de fallas."""
    return ResultadoTest(nombre, tabla, "expresion", _contar(spark, sql_filas_fallidas), severidad, detalle)


def no_vacia(spark, tabla: str, filtro: str = "TRUE", minimo: int = 1, severidad="error") -> ResultadoTest:
    n = _contar(spark, f"SELECT COUNT(*) FROM {tabla} WHERE {filtro}")
    return ResultadoTest(f"no_vacia(>= {minimo} filas)", tabla, "volumen", 0 if n >= minimo else 1, severidad,
                         f"filas encontradas: {n}")


def ejecutar_suite(spark, resultados: list[ResultadoTest], tabla_bitacora: str | None = None,
                   run_id: str = "") -> list[ResultadoTest]:
    """Imprime el resumen, guarda la bitácora y detiene el pipeline si hay errores."""
    print(f"{'ESTADO':6}  {'SEVERIDAD':9}  {'FALLAS':>7}  TEST  ·  TABLA")
    for r in resultados:
        estado = "PASA" if r.aprobado else "FALLA"
        print(f"{estado:6}  {r.severidad:9}  {r.filas_fallidas:7d}  {r.nombre}  ·  {r.tabla}")

    if tabla_bitacora:
        filas = [(run_id,) + r.como_fila() for r in resultados]
        esquema = ("run_id STRING, test STRING, tabla STRING, tipo STRING, severidad STRING, "
                   "estado STRING, filas_fallidas BIGINT, detalle STRING, ejecutado_en TIMESTAMP")
        spark.createDataFrame(filas, esquema).write.mode("append").saveAsTable(tabla_bitacora)

    errores = [r for r in resultados if not r.aprobado and r.severidad == "error"]
    avisos = [r for r in resultados if not r.aprobado and r.severidad != "error"]
    print(f"\n{len(resultados) - len(errores) - len(avisos)} pasan · {len(avisos)} avisos · {len(errores)} errores")
    if errores:
        raise AssertionError(
            "Fallaron tests de calidad; el pipeline se detiene antes de publicar:\n- "
            + "\n- ".join(f"{r.nombre} en {r.tabla} ({r.filas_fallidas} filas)" for r in errores)
        )
    return resultados
