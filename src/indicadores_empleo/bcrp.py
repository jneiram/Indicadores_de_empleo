"""Cliente de la API de series estadísticas del BCRP (sin key).

Formato de la API:
    https://estadisticas.bcrp.gob.pe/estadisticas/series/api/{codigos}/json/{inicio}/{fin}/esp

Reglas que aplica este módulo:
- timeout de conexión y de lectura;
- reintentos con espera exponencial solo ante errores transitorios (429, 5xx, red);
- un 4xx distinto de 429 es un error nuestro: falla sin reintentar;
- valida el *contrato* (que llegue JSON con `config` y `periods`) antes de devolver nada;
- un HTTP 200 con `periods: []` también es un error de contrato.

El parseo (periodos en español y "n.d.") vive aparte, en funciones puras, para poder
probarlo sin red (`tests/test_bcrp.py`).
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone

URL_BASE = "https://estadisticas.bcrp.gob.pe/estadisticas/series/api"
REINTENTABLES = {429, 500, 502, 503, 504}
USER_AGENT = "indicadores-de-empleo-etl/1.0 (proyecto academico)"

MESES = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "set": 9, "sep": 9, "oct": 10, "nov": 11, "dic": 12,
}
VALORES_NULOS = {"", "n.d.", "nd", "n.d", "-", "null", "none"}


class ErrorContratoBCRP(ValueError):
    """La API respondió, pero no con la forma que esperamos."""


@dataclass(frozen=True)
class RespuestaBCRP:
    url: str
    codigos: tuple[str, ...]
    payload: dict
    extraido_en: datetime

    @property
    def payload_texto(self) -> str:
        return json.dumps(self.payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.payload_texto.encode("utf-8")).hexdigest()


def construir_url(codigos: list[str] | tuple[str, ...], inicio: str, fin: str) -> str:
    """`inicio`/`fin` en el formato de la frecuencia: '2024-1' (mensual) o '2024' (anual)."""
    if not codigos:
        raise ValueError("Se necesita al menos un código de serie")
    for codigo in codigos:
        if not re.fullmatch(r"[A-Z]{2}\d{5}[A-Z]{1,2}", codigo):
            raise ValueError(f"Código de serie BCRP inválido: {codigo!r}")
    return f"{URL_BASE}/{'-'.join(codigos)}/json/{inicio}/{fin}/esp"


def validar_contrato(payload: object, codigos: tuple[str, ...]) -> dict:
    """Comprueba la forma mínima de la respuesta. Devuelve el payload si es válido."""
    if not isinstance(payload, dict):
        raise ErrorContratoBCRP(f"Se esperaba un objeto JSON y llegó {type(payload).__name__}")
    if "config" not in payload or "periods" not in payload:
        raise ErrorContratoBCRP(f"Faltan claves 'config'/'periods': {sorted(payload)[:5]}")
    periodos = payload["periods"]
    if not isinstance(periodos, list) or not periodos:
        raise ErrorContratoBCRP("La API devolvió 'periods' vacío (HTTP 200 sin datos)")
    series = payload["config"].get("series", [])
    if len(series) != len(codigos):
        raise ErrorContratoBCRP(f"Se pidieron {len(codigos)} series y llegaron {len(series)}")
    for periodo in periodos[:3]:
        if "name" not in periodo or "values" not in periodo:
            raise ErrorContratoBCRP(f"Periodo sin 'name'/'values': {periodo}")
        if len(periodo["values"]) != len(codigos):
            raise ErrorContratoBCRP("El número de valores por periodo no coincide con las series")
    return payload


def consultar(
    codigos: list[str] | tuple[str, ...],
    inicio: str,
    fin: str,
    intentos: int = 4,
    timeout: tuple[float, float] = (10, 60),
    espera_base: float = 2.0,
    sesion=None,
) -> RespuestaBCRP:
    """Descarga un grupo de series con reintentos y backoff exponencial."""
    import requests  # import diferido: los tests de parseo no necesitan red

    codigos = tuple(codigos)
    url = construir_url(codigos, inicio, fin)
    http = sesion or requests.Session()
    ultimo_error: Exception | None = None
    for intento in range(1, intentos + 1):
        try:
            respuesta = http.get(
                url, timeout=timeout, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}
            )
            if respuesta.status_code in REINTENTABLES:
                raise requests.HTTPError(f"HTTP {respuesta.status_code}", response=respuesta)
            respuesta.raise_for_status()
            tipo = respuesta.headers.get("Content-Type", "")
            if "json" not in tipo and not respuesta.text.lstrip().startswith("{"):
                raise ErrorContratoBCRP(f"Respuesta no JSON (Content-Type={tipo!r})")
            # El BCRP a veces responde en latin-1; se fuerza utf-8 al decodificar.
            respuesta.encoding = respuesta.encoding or "utf-8"
            payload = validar_contrato(respuesta.json(), codigos)
            return RespuestaBCRP(url, codigos, payload, datetime.now(timezone.utc))
        except requests.HTTPError as error:
            codigo = error.response.status_code if error.response is not None else None
            if codigo not in REINTENTABLES or intento == intentos:
                raise
            ultimo_error = error
        except (requests.ConnectionError, requests.Timeout) as error:
            if intento == intentos:
                raise
            ultimo_error = error
        espera = min(espera_base**intento, 60)
        print(f"  BCRP intento {intento}/{intentos} falló ({ultimo_error}); reintento en {espera:.0f}s")
        time.sleep(espera)
    raise RuntimeError(f"No se pudo consultar {url}: {ultimo_error}")


def parsear_periodo(nombre: str) -> tuple[date, str]:
    """Convierte el nombre de periodo del BCRP en (fecha, frecuencia).

    Formatos observados: 'Ene.2025' / 'Set.2024' (mensual), '2025' (anual),
    'T1.25' / 'IT.2025' (trimestral) y '02.Ene.25' (diario).
    """
    texto = nombre.strip()
    if re.fullmatch(r"\d{4}", texto):
        return date(int(texto), 1, 1), "A"
    m = re.fullmatch(r"([A-Za-z]{3})\.(\d{2,4})", texto)
    if m:
        mes = MESES.get(m.group(1).lower())
        if mes is None:
            raise ValueError(f"Mes desconocido en periodo {nombre!r}")
        anio = int(m.group(2))
        return date(anio + 2000 if anio < 100 else anio, mes, 1), "M"
    m = re.fullmatch(r"(\d{1,2})\.([A-Za-z]{3})\.(\d{2,4})", texto)
    if m:
        mes = MESES.get(m.group(2).lower())
        if mes is None:
            raise ValueError(f"Mes desconocido en periodo {nombre!r}")
        anio = int(m.group(3))
        return date(anio + 2000 if anio < 100 else anio, mes, int(m.group(1))), "D"
    m = re.fullmatch(r"(?:T([1-4])\.(\d{2,4})|([IV]{1,3})T\.(\d{4}))", texto)
    if m:
        romanos = {"I": 1, "II": 2, "III": 3, "IV": 4}
        trimestre = int(m.group(1)) if m.group(1) else romanos[m.group(3)]
        anio = int(m.group(2) or m.group(4))
        anio = anio + 2000 if anio < 100 else anio
        return date(anio, 3 * trimestre - 2, 1), "T"
    raise ValueError(f"Formato de periodo BCRP no reconocido: {nombre!r}")


def parsear_valor(texto: object) -> float | None:
    """'n.d.' y vacíos -> None; números con coma de miles -> float."""
    if texto is None:
        return None
    limpio = str(texto).strip().lower()
    if limpio in VALORES_NULOS:
        return None
    try:
        return float(limpio.replace(",", ""))
    except ValueError:
        return None


def sufijo_departamento(nombre_serie: str) -> str:
    """'Afiliados ... por departamentos (número) - Lima (total)' -> 'Lima'."""
    sufijo = nombre_serie.rsplit(" - ", 1)[-1]
    return re.sub(r"\s*\(total\)\s*$", "", sufijo, flags=re.IGNORECASE).strip()


def a_filas(payload: dict, resolver) -> list[dict]:
    """Aplana el payload en filas (código, periodo, valor crudo).

    IMPORTANTE: la API del BCRP **no devuelve las series en el orden pedido**, así que
    cada columna se identifica por su nombre: `resolver(i, nombre)` devuelve el código
    de serie (o None si el nombre no se reconoce; esas filas quedan con codigo=None y
    silver las manda a cuarentena). No descarta nada: el valor queda como texto.
    """
    nombres = [s.get("name", "") for s in payload["config"].get("series", [])]
    codigos = [resolver(i, n) for i, n in enumerate(nombres)]
    filas = []
    for periodo in payload["periods"]:
        for i, codigo in enumerate(codigos):
            crudo = periodo["values"][i] if i < len(periodo["values"]) else None
            filas.append({
                "serie_codigo": codigo,
                "serie_nombre": nombres[i],
                "periodo_crudo": periodo["name"],
                "valor_crudo": None if crudo is None else str(crudo),
            })
    return filas


# ---- grupos de consulta definidos en config/bcrp_series.json ---------------------------------

def grupos_de_config(config: dict) -> list[dict]:
    """Traduce `bcrp_series.json` a grupos de consulta.

    - Cada familia regional es UNA llamada (26 códigos) y cada serie se resuelve por el sufijo
      de departamento de su nombre ('... - Lima (total)' -> CCDD 15; '... - Total' -> 00).
    - Cada serie nacional es su propia llamada (un código: no hay ambigüedad de orden).
    Devuelve [{grupo, familia, codigos, ccdd_por_codigo, resolver, metadatos}].
    """
    from .externas import CCDD_POR_NOMBRE, normalizar

    grupos = []
    for fam in config["familias_regionales"]:
        por_ccdd = dict(fam["codigos"])

        def resolver(_i, nombre, por_ccdd=por_ccdd):
            sufijo = normalizar(sufijo_departamento(nombre))
            ccdd = "00" if sufijo.startswith("TOTAL") else CCDD_POR_NOMBRE.get(sufijo)
            return por_ccdd.get(ccdd) if ccdd else None

        grupos.append({
            "grupo": fam["familia"], "familia": fam["familia"], "codigos": tuple(por_ccdd.values()),
            "ccdd_por_codigo": {c: d for d, c in por_ccdd.items()}, "resolver": resolver,
            "metadatos": {k: fam[k] for k in ("nombre", "unidad", "frecuencia", "regla_anual", "descripcion")},
        })
    for serie in config["series_nacionales"]:
        codigo = serie["codigo"]
        grupos.append({
            "grupo": codigo, "familia": "macro_nacional", "codigos": (codigo,),
            "ccdd_por_codigo": {codigo: "00"}, "resolver": lambda _i, _n, c=codigo: c,
            "metadatos": {k: serie[k] for k in ("nombre", "unidad", "frecuencia", "regla_anual")},
        })
    return grupos


def sobre(grupo: str, respuesta: RespuestaBCRP) -> dict:
    """Envoltura que se guarda en landing y en `data/respaldo/bcrp/` (payload intacto + metadatos)."""
    return {
        "grupo": grupo,
        "url": respuesta.url,
        "codigos": list(respuesta.codigos),
        "extraido_en": respuesta.extraido_en.isoformat(timespec="seconds"),
        "sha256": respuesta.sha256,
        "payload": respuesta.payload,
    }
