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
    "fixtures": ["league_id", "season", "event_month"],
    "teams": ["league_id", "season"],
    "standings": ["league_id", "season"],
}


def _function_body(name: str) -> str:
    match = re.search(rf"def {name}\(\).*?(?=\ndef |\ncounts = )", GLUE, re.S)
    assert match, name
    return match.group(0)


def _glue_columns(entity: str) -> list[str]:
    body = _function_body(f"transform_{entity}")
    # El último .select( ... ).filter( define el esquema final.
    final_select = body[body.rindex(".select(") : body.index(".filter(", body.rindex(".select("))]
    columns = re.findall(r'\.alias\("([a-z_]+)"\)', final_select)
    columns += re.findall(r'^\s*col\("([a-z_]+)"\),\s*$', final_select, re.M)
    return columns


def _catalog_columns(entity: str) -> list[str]:
    block = re.search(rf"{entity}_columns = \[(.*?)\n  \]", CATALOG, re.S)
    assert block, entity
    return re.findall(r'name = "([a-z_]+)"', block.group(1))


def _catalog_partitions(entity: str) -> list[str]:
    block = re.search(
        rf'resource "aws_glue_catalog_table" "{entity}" \{{(.*?)\n\}}', CATALOG, re.S
    )
    assert block, entity
    return re.findall(r'partition_keys \{\s*name = "([a-z_]+)"', block.group(1))


def test_glue_output_matches_catalog() -> None:
    for entity, partitions in PARTITIONS.items():
        written = set(_glue_columns(entity))
        expected = set(_catalog_columns(entity)) | set(partitions)
        assert written == expected, (
            f"{entity}: sobran {sorted(written - expected)}, faltan {sorted(expected - written)}"
        )
        assert _catalog_partitions(entity) == partitions
