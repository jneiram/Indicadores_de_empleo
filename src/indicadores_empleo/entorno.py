"""Contexto común de los notebooks: parámetros validados, nombres de tablas y rutas.

En Databricks los parámetros llegan como *widgets* (parámetros del Job); en local,
como variables de entorno `EMPLEO_<NOMBRE>`. Ningún valor de negocio está escrito a
mano en los notebooks: todo sale de aquí o de `config/*.json`.
"""

from __future__ import annotations

import json
import os
import re
import uuid
from dataclasses import dataclass, field
from pathlib import Path

DEFAULTS = {
    "catalog": "indicadores_empleo",
    "anios": "2024,2025",
    "modo_origen": "auto",        # auto | api | respaldo  (solo afecta a la API del BCRP)
    "bcrp_inicio": "2024-1",
    "bcrp_fin": "2025-12",
    "run_id": "",
}
ESQUEMAS = {
    "bronze": "Capa Bronze: datos crudos tal como llegaron de cada fuente",
    "silver": "Capa Silver: datos limpios, tipados, deduplicados y con cuarentena",
    "gold": "Capa Gold: modelo estrella (hechos y dimensiones) y marts que responden preguntas",
    "bi": "Capa BI: vistas en español, contrato de consumo para Power BI",
    "control": "Control operativo: registro de archivos ingeridos y bitácora de calidad",
}


def raiz_repositorio(desde: Path | None = None) -> Path:
    """Sube desde el directorio actual hasta encontrar la raíz del repo (tiene src/ y config/)."""
    inicio = (desde or Path.cwd()).resolve()
    for carpeta in [inicio, *inicio.parents]:
        if (carpeta / "src" / "indicadores_empleo").is_dir() and (carpeta / "config").is_dir():
            return carpeta
    raise FileNotFoundError(f"No encontré la raíz del repositorio desde {inicio}")


def leer_json(raiz: Path, nombre: str) -> dict:
    return json.loads((raiz / "config" / nombre).read_text(encoding="utf-8"))


def _validar(nombre: str, valor: str) -> str:
    reglas = {
        "catalog": r"[A-Za-z_][A-Za-z0-9_]{0,63}",
        "anios": r"20\d{2}(,20\d{2})*",
        "modo_origen": r"auto|api|respaldo",
        "bcrp_inicio": r"20\d{2}-(1[0-2]|[1-9])",
        "bcrp_fin": r"20\d{2}-(1[0-2]|[1-9])",
        "run_id": r"[A-Za-z0-9_\-]{0,64}",
    }
    if not re.fullmatch(reglas[nombre], valor):
        raise ValueError(f"Parámetro inválido {nombre}={valor!r}")
    return valor


@dataclass
class Contexto:
    raiz: Path
    catalogo: str
    anios: list[int]
    modo_origen: str
    bcrp_inicio: str
    bcrp_fin: str
    run_id: str
    en_databricks: bool = True
    config: dict = field(default_factory=dict)

    @classmethod
    def crear(cls, dbutils=None, raiz: Path | None = None) -> "Contexto":
        valores = {}
        for nombre, defecto in DEFAULTS.items():
            if dbutils is not None:
                dbutils.widgets.text(nombre, defecto)
                valor = dbutils.widgets.get(nombre)
            else:
                valor = os.environ.get(f"EMPLEO_{nombre.upper()}", "")
            # Un widget vacío significa «usa el valor por defecto».
            valores[nombre] = _validar(nombre, (valor or "").strip() or defecto)
        raiz = raiz or raiz_repositorio()
        anios = sorted({int(a) for a in valores["anios"].split(",")})
        ctx = cls(
            raiz=raiz,
            catalogo=valores["catalog"],
            anios=anios,
            modo_origen=valores["modo_origen"],
            bcrp_inicio=valores["bcrp_inicio"],
            bcrp_fin=valores["bcrp_fin"],
            run_id=valores["run_id"] or f"manual-{uuid.uuid4().hex[:12]}",
            en_databricks=dbutils is not None,
        )
        ctx.config = {
            "geografia": leer_json(raiz, "geografia.json"),
            "indicadores": leer_json(raiz, "indicadores.json"),
            "desagregaciones": leer_json(raiz, "desagregaciones.json"),
            "bcrp": leer_json(raiz, "bcrp_series.json"),
        }
        return ctx

    # ---- nombres -------------------------------------------------------------------
    def t(self, esquema: str, tabla: str) -> str:
        return f"{self.catalogo}.{esquema}.{tabla}"

    @property
    def landing(self) -> Path:
        return Path(f"/Volumes/{self.catalogo}/bronze/landing")

    @property
    def exports(self) -> Path:
        return Path(f"/Volumes/{self.catalogo}/bi/exports")

    def resumen(self) -> str:
        return (f"catálogo={self.catalogo} · años={self.anios} · modo_origen={self.modo_origen} · "
                f"BCRP {self.bcrp_inicio}→{self.bcrp_fin} · run_id={self.run_id}")
