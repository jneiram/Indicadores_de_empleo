"""Pruebas sin red del cliente BCRP: periodos en español, 'n.d.' y contrato."""

from datetime import date

import pytest

from indicadores_empleo import bcrp


@pytest.mark.parametrize(
    "texto, esperado",
    [
        ("Ene.2025", (date(2025, 1, 1), "M")),
        ("Set.2024", (date(2024, 9, 1), "M")),  # el BCRP usa "Set", no "Sep"
        ("Dic.25", (date(2025, 12, 1), "M")),
        ("2025", (date(2025, 1, 1), "A")),
        ("02.Ene.25", (date(2025, 1, 2), "D")),
        ("T3.25", (date(2025, 7, 1), "T")),
    ],
)
def test_parsear_periodo(texto, esperado):
    assert bcrp.parsear_periodo(texto) == esperado


def test_periodo_desconocido_falla():
    with pytest.raises(ValueError):
        bcrp.parsear_periodo("Xyz.2025")


@pytest.mark.parametrize(
    "texto, esperado",
    [("3.45", 3.45), ("1,234.5", 1234.5), ("n.d.", None), ("", None), (None, None), ("abc", None)],
)
def test_parsear_valor(texto, esperado):
    assert bcrp.parsear_valor(texto) == esperado


def test_url_valida_codigos():
    url = bcrp.construir_url(["PN01273PM", "PD04722MM"], "2024-1", "2025-12")
    assert url.endswith("/PN01273PM-PD04722MM/json/2024-1/2025-12/esp")
    with pytest.raises(ValueError):
        bcrp.construir_url(["DROP TABLE"], "2024", "2025")


def test_contrato_periods_vacio_es_error():
    payload = {"config": {"series": [{"name": "x"}]}, "periods": []}
    with pytest.raises(bcrp.ErrorContratoBCRP):
        bcrp.validar_contrato(payload, ("PN01273PM",))


def test_contrato_numero_de_series():
    payload = {"config": {"series": [{"name": "a"}]}, "periods": [{"name": "Ene.2025", "values": ["1"]}]}
    with pytest.raises(bcrp.ErrorContratoBCRP):
        bcrp.validar_contrato(payload, ("PN01273PM", "PD04722MM"))


def test_a_filas_mapea_por_nombre_no_por_posicion():
    # La API devuelve primero Lima aunque se haya pedido primero Amazonas.
    payload = {
        "config": {"series": [{"name": "Afiliados ... (número) - Lima"},
                              {"name": "Afiliados ... (número) - Amazonas"}]},
        "periods": [{"name": "Ene.2025", "values": ["4702278", "n.d."]}],
    }
    por_depto = {"Lima": "RD13730DM", "Amazonas": "RD13716DM"}
    filas = bcrp.a_filas(payload, lambda i, n: por_depto.get(bcrp.sufijo_departamento(n)))
    assert {f["serie_codigo"]: f["valor_crudo"] for f in filas} == {"RD13730DM": "4702278", "RD13716DM": "n.d."}


def test_sufijo_departamento():
    assert bcrp.sufijo_departamento("Crédito directo ... - fin de periodo (millones S/) - Lima (total)") == "Lima"
    assert bcrp.sufijo_departamento("Afiliados ... - San Martín") == "San Martín"
