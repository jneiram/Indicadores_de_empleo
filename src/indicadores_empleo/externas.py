"""Lectores de las dos fuentes externas locales (funciones puras con pandas/openpyxl).

1. MINEM · Boletín Estadístico Minero (BEM), Tabla 10 «Empleo directo en minería según
   departamento y género». Un .xlsx por mes; la fecha se lee de la celda F4, no del
   nombre del archivo; las filas vienen ordenadas por tamaño (posición no fija).
2. MIDAGRI · Valor Bruto de la Producción agropecuaria (VBP) por departamento, producto
   y mes (`DATA_VBP.xlsx`, hoja `Hoja2`).

Bronze guarda las filas tal cual (como texto); estas funciones devuelven esas filas
crudas. La tipificación, el mapeo a CCDD y la cuarentena ocurren en silver.
"""

from __future__ import annotations

import re
import unicodedata
from pathlib import Path

MESES_TEXTO = {
    "ENERO": 1, "FEBRERO": 2, "MARZO": 3, "ABRIL": 4, "MAYO": 5, "JUNIO": 6, "JULIO": 7,
    "AGOSTO": 8, "SETIEMBRE": 9, "SEPTIEMBRE": 9, "OCTUBRE": 10, "NOVIEMBRE": 11, "DICIEMBRE": 12,
}

# Nombre normalizado (mayúsculas, sin tildes) -> CCDD del INEI
CCDD_POR_NOMBRE = {
    "AMAZONAS": "01", "ANCASH": "02", "APURIMAC": "03", "AREQUIPA": "04", "AYACUCHO": "05",
    "CAJAMARCA": "06", "CALLAO": "07", "CUSCO": "08", "HUANCAVELICA": "09", "HUANUCO": "10",
    "ICA": "11", "JUNIN": "12", "LA LIBERTAD": "13", "LAMBAYEQUE": "14", "LIMA": "15",
    "LORETO": "16", "MADRE DE DIOS": "17", "MOQUEGUA": "18", "PASCO": "19", "PIURA": "20",
    "PUNO": "21", "SAN MARTIN": "22", "TACNA": "23", "TUMBES": "24", "UCAYALI": "25",
}


def normalizar(texto: object) -> str:
    """'Áncash ' -> 'ANCASH'; 'Madre De Dios' -> 'MADRE DE DIOS'."""
    if texto is None:
        return ""
    s = unicodedata.normalize("NFKD", str(texto))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", s).strip().upper()


def ccdd_de(nombre: object) -> str | None:
    return CCDD_POR_NOMBRE.get(normalizar(nombre))


def leer_bem_tabla10(ruta: str | Path) -> dict:
    """Lee la Tabla 10 de un BEM. Devuelve {anio, mes, filas[], total_publicado, titulo}.

    `filas` = [{departamento, varones, mujeres, total}] en texto crudo (como llegó).
    Falla si no encuentra la hoja, la fecha o la fila TOTAL (contrato del archivo).
    """
    import openpyxl

    libro = openpyxl.load_workbook(ruta, read_only=True, data_only=True)
    hojas = [h for h in libro.sheetnames if h.strip().startswith("10")]
    if not hojas:
        raise ValueError(f"{Path(ruta).name}: no tiene la hoja '10. EMPLEO'")
    hoja = libro[hojas[0]]
    titulo = str(hoja["F4"].value or "")
    m = re.search(r"-\s*([A-ZÁÉÍÓÚa-záéíóú]+)\s+(\d{4})\s*$", titulo.strip())
    if not m or normalizar(m.group(1)) not in MESES_TEXTO:
        raise ValueError(f"{Path(ruta).name}: no se pudo leer mes/año de F4 = {titulo!r}")
    mes, anio = MESES_TEXTO[normalizar(m.group(1))], int(m.group(2))

    filas, total_publicado = [], None
    for dep, varones, mujeres, total, _part in hoja.iter_rows(min_row=6, min_col=6, max_col=10,
                                                             values_only=True):
        if dep is None and total is None:
            continue
        etiqueta = normalizar(dep)
        if etiqueta.startswith("TOTAL"):
            total_publicado = total
            break
        filas.append({
            "departamento": None if dep is None else str(dep),
            "varones": None if varones is None else str(varones),
            "mujeres": None if mujeres is None else str(mujeres),
            "total": None if total is None else str(total),
        })
    libro.close()
    if total_publicado is None:
        raise ValueError(f"{Path(ruta).name}: no se encontró la fila TOTAL de la Tabla 10")
    return {"anio": anio, "mes": mes, "titulo": titulo, "filas": filas,
            "total_publicado": str(total_publicado)}


def leer_vbp(ruta: str | Path, anios: list[int] | None = None):
    """Lee `Hoja2` de DATA_VBP.xlsx como texto (pandas). Filtra años si se indican."""
    import pandas as pd

    df = pd.read_excel(ruta, sheet_name="Hoja2", dtype=str, engine="openpyxl")
    df.columns = [normalizar(c).replace(" ", "_") for c in df.columns]
    esperadas = {"ANIO", "COD_DEPARTAMENTO", "DEPARTAMENTO", "PRODUCTO", "MES", "PRODUCCION", "PRECIO", "VBP", "TIPO"}
    faltan = esperadas - set(df.columns)
    if faltan:
        raise ValueError(f"DATA_VBP.xlsx: faltan columnas {sorted(faltan)}; llegaron {list(df.columns)}")
    if anios:
        df = df[df["ANIO"].str.strip().isin([str(a) for a in anios])]
    return df.reset_index(drop=True)
