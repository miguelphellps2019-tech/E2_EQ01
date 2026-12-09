"""Contrato de esquema: lo que escribe Glue == lo que declara el Glue Catalog.

``SCHEMAS`` y ``PARTITIONS`` de ``src/glue/raw_to_curated.py`` (importados
directamente, sin Spark) se comparan con ``infrastructure/terraform/catalog.tf``
en nombre, **tipo** y orden de partición. Si alguien cambia una columna en un
lado y no en el otro, Athena devolvería NULL o fallaría al leer el Parquet.
"""

from __future__ import annotations

import importlib
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = (ROOT / "infrastructure" / "terraform" / "catalog.tf").read_text(encoding="utf-8")
glue_job = importlib.import_module("src.glue.raw_to_curated")


def _catalog_columns(entity: str) -> list[tuple[str, str]]:
    block = re.search(rf"{entity}_columns = \[(.*?)\n  \]", CATALOG, re.S)
    assert block, entity
    return re.findall(r'name = "([a-z_0-9]+)", type = "([a-z]+)"', block.group(1))


def _catalog_partitions(entity: str) -> list[tuple[str, str]]:
    block = re.search(
        rf'resource "aws_glue_catalog_table" "{entity}" \{{(.*?)\n\}}', CATALOG, re.S
    )
    assert block, entity
    return re.findall(
        r'partition_keys \{\s*name = "([a-z_]+)"\s*type = "([a-z]+)"', block.group(1)
    )


def test_glue_columns_match_catalog_names_and_types() -> None:
    for entity in glue_job.ENTITIES:
        assert glue_job.SCHEMAS[entity] == _catalog_columns(entity), entity


def test_glue_partitions_match_catalog() -> None:
    for entity in glue_job.ENTITIES:
        assert glue_job.PARTITIONS[entity] == _catalog_partitions(entity), entity


def test_athena_queries_only_use_catalog_columns() -> None:
    """Cada columna citada como s.<col> en las consultas existe en games o standings."""

    known = {name for name, _ in _catalog_columns("games") + _catalog_columns("standings")}
    known |= {"league_id", "season", "event_month"}
    for path in (ROOT / "athena" / "queries").glob("*.sql"):
        sql = re.sub(r"--.*", "", path.read_text(encoding="utf-8"))
        sql = re.sub(r"'[^']*'", "''", sql)
        for ref in re.findall(r"\bs\.([a-z_]+)", sql):
            assert ref in known, f"{path.name}: columna desconocida s.{ref}"
