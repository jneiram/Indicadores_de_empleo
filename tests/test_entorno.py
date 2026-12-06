"""Pruebas del contexto: parámetros validados (nada de SQL inyectable) y configuración coherente."""

import pytest

from indicadores_empleo import entorno


@pytest.mark.parametrize("nombre, valor", [
    ("catalog", "indicadores_empleo"), ("anios", "2024,2025"), ("modo_origen", "respaldo"),
    ("bcrp_inicio", "2024-1"), ("bcrp_fin", "2025-12"), ("run_id", "123456"),
])
def test_parametros_validos(nombre, valor):
    assert entorno._validar(nombre, valor) == valor


@pytest.mark.parametrize("nombre, valor", [
    ("catalog", "x; DROP TABLE y"), ("anios", "2024;2025"), ("modo_origen", "web"), ("bcrp_fin", "2025-13"),
])
def test_parametros_invalidos(nombre, valor):
    with pytest.raises(ValueError):
        entorno._validar(nombre, valor)


def test_contexto_local_lee_config(monkeypatch):
    monkeypatch.setenv("EMPLEO_ANIOS", "2025,2024")
    ctx = entorno.Contexto.crear()
    assert ctx.anios == [2024, 2025]
    assert ctx.t("gold", "fct") == "indicadores_empleo.gold.fct"
    dominios = ctx.config["geografia"]["dominios"]
    publicados = [d for d in dominios if d["publicado"] and d["nivel"] == "departamento"]
    mapa = [d for d in dominios if d["unidad_mapa"]]
    assert len(publicados) == 25 and len(mapa) == 24
    ids_desag = {d["id"] for d in ctx.config["desagregaciones"]["desagregaciones"]}
    for ind in ctx.config["indicadores"]["indicadores"]:
        assert set(ind["desagregaciones"]) <= ids_desag
