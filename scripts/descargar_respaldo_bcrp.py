"""Regenera el respaldo local de la API del BCRP (`data/respaldo/bcrp/<grupo>.json`).

El notebook 01 usa estos archivos cuando la API no responde o cuando el cómputo no tiene
salida a internet (modo_origen=auto o respaldo). Uso, desde la raíz del repo:

    python scripts/descargar_respaldo_bcrp.py 2024-1 2025-12
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))

from indicadores_empleo import bcrp  # noqa: E402


def main(inicio: str = "2024-1", fin: str = "2025-12") -> None:
    config = json.loads((RAIZ / "config" / "bcrp_series.json").read_text(encoding="utf-8"))
    destino = RAIZ / "data" / "respaldo" / "bcrp"
    destino.mkdir(parents=True, exist_ok=True)
    for g in bcrp.grupos_de_config(config):
        respuesta = bcrp.consultar(g["codigos"], inicio, fin)
        filas = bcrp.a_filas(respuesta.payload, g["resolver"])
        sin_resolver = sorted({f["serie_nombre"] for f in filas if f["serie_codigo"] is None})
        if sin_resolver:
            raise SystemExit(f"{g['grupo']}: series sin resolver {sin_resolver}")
        ruta = destino / f"{g['grupo']}.json"
        ruta.write_text(json.dumps(bcrp.sobre(g["grupo"], respuesta), ensure_ascii=False, indent=1),
                        encoding="utf-8")
        periodos = [p["name"] for p in respuesta.payload["periods"]]
        print(f"{g['grupo']:>16}: {len(g['codigos'])} series, {len(periodos)} periodos "
              f"({periodos[0]} → {periodos[-1]}) -> {ruta.relative_to(RAIZ)}")


if __name__ == "__main__":
    main(*sys.argv[1:3])
