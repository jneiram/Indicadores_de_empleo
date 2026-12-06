"""Pruebas de utilidades sin Spark: separación de sentencias SQL y huella SHA-256."""

from pathlib import Path

from indicadores_empleo.utilidades import sentencias_sql, sha256_archivo

RAIZ = Path(__file__).resolve().parents[1]


def test_punto_y_coma_en_comentario_no_parte_la_sentencia():
    texto = "-- nota: a; b\n-- P1. Pregunta uno\nSELECT 1;\n-- P2. Pregunta dos\nSELECT\n  2 ;\n"
    assert sentencias_sql(texto) == [("P1. Pregunta uno", "SELECT 1"), ("P2. Pregunta dos", "SELECT\n  2")]


def test_ultima_sentencia_sin_punto_y_coma():
    assert sentencias_sql("SELECT 1;\nSELECT 2") == [("consulta", "SELECT 1"), ("consulta", "SELECT 2")]


def test_preguntas_de_negocio_se_separan_en_seis_consultas():
    texto = (RAIZ / "sql" / "preguntas_negocio.sql").read_text(encoding="utf-8")
    sentencias = sentencias_sql(texto)
    assert [t.split(".")[0] for t, _ in sentencias] == ["P1", "P2", "P3", "P4", "P4b", "P5"]
    for _, consulta in sentencias:
        assert consulta.lstrip().upper().startswith("SELECT")
        assert "--" not in consulta and ";" not in consulta


def test_sha256_archivo(tmp_path):
    archivo = tmp_path / "a.txt"
    archivo.write_bytes(b"abc")
    assert sha256_archivo(archivo) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
