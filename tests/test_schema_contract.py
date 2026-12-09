"""Contrato de esquema: columnas que escribe Glue == columnas del Glue Catalog.

Spark/Glue no se puede ejecutar localmente sin Java. Esta prueba estática
compara los alias de ``src/glue/raw_to_curated.py`` con las columnas y llaves
de partición de ``infrastructure/terraform/catalog.tf``. Si alguien renombra
una columna en un lado y no en el otro, Athena devolvería NULL sin avisar.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GLUE = (ROOT / "src" / "glue" / "raw_to_curated.py").read_text(encoding="utf-8")
CATALOG = (ROOT / "infrastructure" / "terraform" / "catalog.tf").read_text(encoding="utf-8")

PARTITIONS = {
    "games": ["league_id", "season", "event_month"],
    "teams": ["league_id", "season"],
    "standings": ["league_id", "season"],
}


def _function_body(name: str) -> str:
    match = re.search(rf"def {name}\(\).*?(?=\ndef |\ncounts = )", GLUE, re.S)
    assert match, name
    return match.group(0)


def _score_columns() -> set[str]:
    """Replica la generación de columnas de marcador de transform_games."""

    names = set()
    for side in ("home", "away"):
        for part in ("quarter_1", "quarter_2", "quarter_3", "quarter_4", "overtime", "total"):
            names.add(f"{side}_{'points' if part == 'total' else part.replace('quarter_', 'q')}")
    return names


def _glue_columns(entity: str) -> set[str]:
    body = _function_body(f"transform_{entity}")
    final_select = body[body.index(".select(") : body.index(".filter(")]
    columns = set(re.findall(r'\.alias\("([a-z_0-9]+)"\)', final_select))
    columns |= set(re.findall(r'^\s*col\("([a-z_0-9]+)"\),\s*$', final_select, re.M))
    if "*score_columns" in final_select:
        columns |= _score_columns()
    return columns


def _catalog_columns(entity: str) -> set[str]:
    block = re.search(rf"{entity}_columns = \[(.*?)\n  \]", CATALOG, re.S)
    assert block, entity
    return set(re.findall(r'name = "([a-z_0-9]+)"', block.group(1)))


def _catalog_partitions(entity: str) -> list[str]:
    block = re.search(
        rf'resource "aws_glue_catalog_table" "{entity}" \{{(.*?)\n\}}', CATALOG, re.S
    )
    assert block, entity
    return re.findall(r'partition_keys \{\s*name = "([a-z_]+)"', block.group(1))


def test_glue_output_matches_catalog() -> None:
    for entity, partitions in PARTITIONS.items():
        written = _glue_columns(entity)
        expected = _catalog_columns(entity) | set(partitions)
        assert written == expected, (
            f"{entity}: sobran {sorted(written - expected)}, faltan {sorted(expected - written)}"
        )
        assert _catalog_partitions(entity) == partitions


def test_athena_queries_only_use_catalog_columns() -> None:
    """Cada columna citada en las consultas existe en games o standings."""

    known = (
        _catalog_columns("games") | _catalog_columns("standings") | {"league_id", "season", "event_month"}
    )
    for path in (ROOT / "athena" / "queries").glob("*.sql"):
        sql = re.sub(r"--.*", "", path.read_text(encoding="utf-8"))
        sql = re.sub(r"'[^']*'", "''", sql)
        for ref in re.findall(r"\bs\.([a-z_]+)", sql):
            assert ref in known, f"{path.name}: columna desconocida s.{ref}"
        for name in ("home_points", "away_points", "status_short", "stage", "kickoff", "week"):
            if name in sql:
                assert name in known
