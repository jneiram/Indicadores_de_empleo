"""Pruebas de los lectores de fuentes externas sobre los archivos reales del repositorio."""

from pathlib import Path

import pytest

from indicadores_empleo import externas

RAIZ = Path(__file__).resolve().parents[1]
BEM = sorted((RAIZ / "data" / "externas" / "minem_bem").glob("*.xlsx"))


@pytest.mark.parametrize("texto, esperado", [
    ("Áncash ", "ANCASH"), ("Madre De Dios", "MADRE DE DIOS"), ("  san   martín", "SAN MARTIN"), (None, ""),
])
def test_normalizar(texto, esperado):
    assert externas.normalizar(texto) == esperado


def test_ccdd_de_incluye_callao_y_rechaza_notas():
    assert externas.ccdd_de("CALLAO") == "07"
    assert externas.ccdd_de("Huánuco") == "10"
    assert externas.ccdd_de("8") is None


def test_hay_boletines_de_los_dos_anios():
    anios = {externas.leer_bem_tabla10(p)["anio"] for p in BEM}
    assert anios == {2024, 2025}
    assert len(BEM) == 23  # 12 de 2024 + 11 de 2025 (octubre de 2025 no se publicó en la carpeta)


@pytest.mark.parametrize("ruta", BEM, ids=lambda p: p.name[:30])
def test_bem_tabla10_cuadra_con_total(ruta):
    """La suma de las filas que son departamentos = fila TOTAL publicada (las notas al pie se descartan)."""
    tabla = externas.leer_bem_tabla10(ruta)
    suma = sum(float(f["total"]) for f in tabla["filas"] if externas.ccdd_de(f["departamento"]) and f["total"])
    assert suma == pytest.approx(float(tabla["total_publicado"]))
    assert 1 <= tabla["mes"] <= 12
