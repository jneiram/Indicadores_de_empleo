"""El respaldo versionado del BCRP (plan B sin internet) cumple el contrato y se resuelve completo."""

import json
from pathlib import Path

import pytest

from indicadores_empleo import bcrp

RAIZ = Path(__file__).resolve().parents[1]
CONFIG = json.loads((RAIZ / "config" / "bcrp_series.json").read_text(encoding="utf-8"))
GRUPOS = bcrp.grupos_de_config(CONFIG)


def test_codigos_regionales_siguen_la_formula_del_catalogo():
    bases = {"spp_afiliados": (13715, 1), "credito_directo": (13559, 3), "depositos": (13637, 3)}
    for fam in CONFIG["familias_regionales"]:
        base, paso = bases[fam["familia"]]
        for ccdd, codigo in fam["codigos"].items():
            if ccdd != "00":
                assert codigo == f"RD{base + paso * int(ccdd)}DM"


@pytest.mark.parametrize("grupo", GRUPOS, ids=lambda g: g["grupo"])
def test_respaldo_valido_y_resuelto(grupo):
    sobre = json.loads((RAIZ / "data" / "respaldo" / "bcrp" / f"{grupo['grupo']}.json").read_text(encoding="utf-8"))
    bcrp.validar_contrato(sobre["payload"], tuple(sobre["codigos"]))
    filas = bcrp.a_filas(sobre["payload"], grupo["resolver"])
    assert all(f["serie_codigo"] for f in filas), "hay series cuyo nombre no se pudo resolver"
    assert {f["serie_codigo"] for f in filas} == set(grupo["codigos"])
    periodos = {bcrp.parsear_periodo(p["name"])[0].year for p in sobre["payload"]["periods"]}
    assert periodos == {2024, 2025}
