"""Estimación de totales y razones con su precisión (ee, CV, IC 95 %) en PySpark.

Método: linealización de Taylor con conglomerados últimos (*ultimate cluster*), con
reemplazo y sin corrección por población finita; es lo que hacen Stata `svy` y R
`survey` para un diseño estratificado por conglomerados.

    total  Ŷ = Σ w·y                      t_hk = Σ_{i∈k} w_i·y_i
    razón  R̂ = Ŷ/X̂                        t_hk = Σ_{i∈k} w_i·(y_i − R̂·x_i) / X̂
    V      = Σ_h  n_h/(n_h−1) · (Σ_k t_hk² − (Σ_k t_hk)²/n_h)

h = estrato (CCDD), k = UPM (conglomerado del año). `n_h` se cuenta en el universo
COMPLETO del estrato: las UPM sin personas del dominio aportan t_hk = 0, que no suma a
Σt ni a Σt² pero sí cuenta en n_h. Esa es la varianza correcta de un dominio (subpoblación)
sin tener que rellenar con ceros.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

Z_95 = 1.959964


def apilar(personas: DataFrame, columnas_geo: list[str], desagregaciones: dict[str, str]) -> DataFrame:
    """Explota cada persona a una fila por (dominio geográfico × desagregación × categoría).

    - `columnas_geo`: columnas con el id_geo de cada nivel (p. ej. ['geo_nacional', 'geo_publicado',
      'geo_mapa']). Los valores nulos (p. ej. geo_mapa fuera de Lima) se descartan.
    - `desagregaciones`: {id_desagregacion: columna}. Siempre se añade ('total', '0').
    """
    geos = F.array(*[F.col(c) for c in columnas_geo])
    pares = [F.struct(F.lit("total").alias("desagregacion"), F.lit("0").alias("categoria"))]
    pares += [
        F.struct(F.lit(d).alias("desagregacion"), F.col(c).cast("string").alias("categoria"))
        for d, c in desagregaciones.items()
    ]
    return (
        personas
        .withColumn("id_geo", F.explode(geos))
        .where(F.col("id_geo").isNotNull())
        .withColumn("_d", F.explode(F.array(*pares)))
        .withColumn("desagregacion", F.col("_d.desagregacion"))
        .withColumn("categoria", F.col("_d.categoria"))
        .drop("_d")
        .where(F.col("categoria").isNotNull())
    )


def estimar(
    universo: DataFrame,
    apiladas: DataFrame,
    componentes: list[str],
    indicadores: list[dict],
    celda: tuple[str, ...] = ("anio", "id_geo", "desagregacion", "categoria"),
    estrato: str = "estrato",
    upm: str = "upm",
    peso: str = "factor",
    materializar=None,
) -> DataFrame:
    """Devuelve una fila por celda × indicador con valor, numerador, denominador, n, ee, cv, IC.

    `universo`  : una fila por persona (para contar n_h = UPM por estrato y año).
    `apiladas`  : salida de `apilar`.
    `componentes`: banderas 0/1 usadas por los indicadores (es_pet, es_pea, ...).
    `indicadores`: [{"id", "numerador", "denominador" (o None), "escala"}].
    `materializar`: función opcional `df -> df` que persiste el agregado por UPM (p. ej. en una
        tabla Delta temporal). El cómputo serverless no admite `.cache()`; sin esto, el
        agregado se recalcularía una vez por indicador.
    """
    celda = list(celda)

    # n_h: UPM distintas por estrato y año, en el universo completo.
    n_h = universo.groupBy("anio", estrato).agg(F.countDistinct(upm).alias("n_h"))

    # Totales ponderados y conteos por celda × estrato × UPM (una sola pasada).
    # Ojo: Spark resuelve nombres sin distinguir mayúsculas; por eso los totales de la celda se
    # llaman `tot_y_*` / `tot_n_*` y no `Y_*` / `N_*` (chocarían con `y_*` / `n_*` en el join).
    por_upm = apiladas.groupBy(*celda, estrato, upm).agg(
        *[F.sum(F.col(peso) * F.col(c)).alias(f"y_{c}") for c in componentes],
        *[F.sum(F.col(c)).alias(f"n_{c}") for c in componentes],
    )
    if materializar is not None:
        por_upm = materializar(por_upm)

    por_celda = por_upm.groupBy(*celda).agg(
        *[F.sum(f"y_{c}").alias(f"tot_y_{c}") for c in componentes],
        *[F.sum(f"n_{c}").cast("long").alias(f"tot_n_{c}") for c in componentes],
        F.countDistinct(upm).alias("n_upm"),
    )

    salidas = []
    for ind in indicadores:
        num, den = ind["numerador"], ind.get("denominador")
        escala = float(ind.get("escala", 1))
        cols_celda = [*celda, f"tot_y_{num}"] + ([f"tot_y_{den}"] if den else [])
        base = por_upm.join(por_celda.select(*cols_celda), on=celda)
        if den:
            t = (F.col(f"y_{num}") - F.col(f"tot_y_{num}") / F.col(f"tot_y_{den}") * F.col(f"y_{den}")) / F.col(f"tot_y_{den}")
        else:
            t = F.col(f"y_{num}")

        por_estrato = (
            base.withColumn("_t", t)
            .groupBy(*celda, estrato)
            .agg(F.sum("_t").alias("s1"), F.sum(F.col("_t") * F.col("_t")).alias("s2"))
            .join(n_h, on=["anio", estrato])
            .withColumn(
                "v_h",
                F.when(F.col("n_h") > 1,
                       F.col("n_h") / (F.col("n_h") - 1) * (F.col("s2") - F.col("s1") * F.col("s1") / F.col("n_h")))
                .otherwise(F.lit(0.0)),
            )
        )
        varianza = por_estrato.groupBy(*celda).agg(F.sum("v_h").alias("varianza"))

        est = por_celda.join(varianza, on=celda, how="left")
        ee = F.sqrt(F.greatest(F.coalesce(F.col("varianza"), F.lit(0.0)), F.lit(0.0))) * escala
        if den:
            est = est.select(
                *celda,
                F.lit(ind["id"]).alias("id_indicador"),
                (F.col(f"tot_y_{num}") / F.col(f"tot_y_{den}") * escala).alias("valor"),
                F.col(f"tot_y_{num}").alias("numerador"),
                F.col(f"tot_y_{den}").alias("denominador"),
                F.col(f"tot_n_{den}").alias("n_muestra"),
                ee.alias("ee"),
                "n_upm",
            )
        else:
            est = est.select(
                *celda,
                F.lit(ind["id"]).alias("id_indicador"),
                (F.col(f"tot_y_{num}") * escala).alias("valor"),
                F.col(f"tot_y_{num}").alias("numerador"),
                F.lit(None).cast("double").alias("denominador"),
                F.col(f"tot_n_{num}").alias("n_muestra"),
                ee.alias("ee"),
                "n_upm",
            )
        salidas.append(est)

    resultado = salidas[0]
    for df in salidas[1:]:
        resultado = resultado.unionByName(df)
    return (
        resultado
        .withColumn("cv", F.when(F.col("valor") != 0, F.col("ee") / F.abs(F.col("valor")) * 100))
        .withColumn("ic_inferior", F.col("valor") - Z_95 * F.col("ee"))
        .withColumn("ic_superior", F.col("valor") + Z_95 * F.col("ee"))
    )


def clasificar_confiabilidad(df: DataFrame, cv_referencial: float = 15.0, cv_supresion: float = 30.0,
                             n_minimo: int = 30) -> DataFrame:
    """Regla de publicación del tablero EPEN (la misma del tablero Angular de referencia).

    - `suprimido`  : menos de `n_minimo` casos o CV > `cv_supresion` → no se publica («—»);
    - `referencial`: CV > `cv_referencial` → se publica con «†»;
    - `confiable`  : el resto.
    """
    return df.withColumn(
        "confiabilidad",
        F.when((F.col("n_muestra") < n_minimo) | F.col("cv").isNull() | (F.col("cv") > cv_supresion),
               F.lit("suprimido"))
        .when(F.col("cv") > cv_referencial, F.lit("referencial"))
        .otherwise(F.lit("confiable")),
    ).withColumn("publicable", F.col("confiabilidad") != "suprimido")
