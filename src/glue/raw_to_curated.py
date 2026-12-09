"""AWS Glue job: API-Sports American Football (NFL) raw JSON -> curated Parquet.

Input layout
------------
s3://<bucket>/raw/source=api_sports/entity=<entity>/ingestion_date=YYYY-MM-DD/run_id=<id>.json

Output layout
-------------
games:     curated/games/league_id=<id>/season=<yyyy>/event_month=<yyyy-MM>/
teams:     curated/teams/league_id=<id>/season=<yyyy>/
standings: curated/standings/league_id=<id>/season=<yyyy>/

Diseño
------
- El aplanado del JSON es **Python puro** (funciones ``flatten_*``): no depende
  de Spark, así que se prueba localmente con pytest (tests/test_glue_transforms.py).
- ``SCHEMAS`` es la única fuente de verdad de columnas y tipos. Spark recibe un
  esquema explícito: no hay inferencia de esquema que pueda variar o fallar.
- Spark solo crea el DataFrame y escribe Parquet particionado.
- La temporada anterior se borra con boto3 antes de escribir: cada corrida trae
  la temporada completa, así un partido reprogramado no queda duplicado en otro mes.
- Cualquier error se imprime con traceback completo y se relanza, para que el
  ``ErrorMessage`` de Glue y el log ``/error`` digan exactamente qué falló.
"""

from __future__ import annotations

import json
import sys
import traceback
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping

ENTITIES = ("games", "teams", "standings")

# Columnas de datos (mismo orden y tipos que infrastructure/terraform/catalog.tf).
SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "games": [
        ("game_id", "bigint"),
        ("stage", "string"),
        ("week", "string"),
        ("kickoff", "timestamp"),
        ("venue_name", "string"),
        ("venue_city", "string"),
        ("status_short", "string"),
        ("status_long", "string"),
        ("league_name", "string"),
        ("home_team_id", "bigint"),
        ("home_team_name", "string"),
        ("away_team_id", "bigint"),
        ("away_team_name", "string"),
        ("home_q1", "int"),
        ("home_q2", "int"),
        ("home_q3", "int"),
        ("home_q4", "int"),
        ("home_overtime", "int"),
        ("home_points", "int"),
        ("away_q1", "int"),
        ("away_q2", "int"),
        ("away_q3", "int"),
        ("away_q4", "int"),
        ("away_overtime", "int"),
        ("away_points", "int"),
        ("run_id", "string"),
        ("ingested_at", "timestamp"),
        ("source_file", "string"),
    ],
    "teams": [
        ("team_id", "bigint"),
        ("team_name", "string"),
        ("team_code", "string"),
        ("city", "string"),
        ("coach", "string"),
        ("owner", "string"),
        ("stadium", "string"),
        ("established_year", "int"),
        ("logo_url", "string"),
        ("run_id", "string"),
        ("ingested_at", "timestamp"),
        ("source_file", "string"),
    ],
    "standings": [
        ("position", "int"),
        ("team_id", "bigint"),
        ("team_name", "string"),
        ("conference", "string"),
        ("division", "string"),
        ("won", "int"),
        ("lost", "int"),
        ("ties", "int"),
        ("points_for", "int"),
        ("points_against", "int"),
        ("points_difference", "int"),
        ("record_home", "string"),
        ("record_road", "string"),
        ("record_conference", "string"),
        ("record_division", "string"),
        ("streak", "string"),
        ("run_id", "string"),
        ("ingested_at", "timestamp"),
        ("source_file", "string"),
    ],
}

PARTITIONS: dict[str, list[tuple[str, str]]] = {
    "games": [("league_id", "int"), ("season", "int"), ("event_month", "string")],
    "teams": [("league_id", "int"), ("season", "int")],
    "standings": [("league_id", "int"), ("season", "int")],
}

BUSINESS_KEYS: dict[str, tuple[str, ...]] = {
    "games": ("game_id",),
    "teams": ("league_id", "season", "team_id"),
    "standings": ("league_id", "season", "team_id"),
}

SCORE_PARTS = (
    ("quarter_1", "q1"),
    ("quarter_2", "q2"),
    ("quarter_3", "q3"),
    ("quarter_4", "q4"),
    ("overtime", "overtime"),
    ("total", "points"),
)


# --------------------------------------------------------------------------
# Funciones puras (sin Spark ni AWS): se prueban localmente.
# --------------------------------------------------------------------------


def dig(record: Any, path: str) -> Any:
    """Valor anidado ``a.b.c`` o None si falta cualquier nivel."""

    current = record
    for part in path.split("."):
        if not isinstance(current, Mapping):
            return None
        current = current.get(part)
    return current


def first_of(record: Any, paths: Iterable[str]) -> Any:
    for path in paths:
        value = dig(record, path)
        if value is not None and value != "":
            return value
    return None


def to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return None


def to_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    text = str(value)
    return text if text != "" else None


def parse_timestamp(value: Any) -> datetime | None:
    """ISO 8601 (con o sin zona) o epoch en segundos -> datetime UTC."""

    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return datetime.fromtimestamp(int(value), tz=timezone.utc)
    text = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def game_kickoff(date_block: Any) -> datetime | None:
    """game.date como {timezone, date, time, timestamp} o como texto ISO."""

    if isinstance(date_block, Mapping):
        timestamp = to_int(date_block.get("timestamp"))
        if timestamp:
            return datetime.fromtimestamp(timestamp, tz=timezone.utc)
        if date_block.get("date"):
            return parse_timestamp(f"{date_block['date']}T{date_block.get('time') or '00:00'}")
        return None
    return parse_timestamp(date_block)


def coerce(value: Any, dtype: str) -> Any:
    if dtype in ("int", "bigint"):
        return to_int(value)
    if dtype == "timestamp":
        return value if isinstance(value, datetime) else parse_timestamp(value)
    return to_str(value)


def run_metadata(document: Mapping[str, Any], source_file: str) -> dict[str, Any]:
    metadata = document.get("metadata") or {}
    return {
        "league_id": to_int(metadata.get("league_id")),
        "season": to_int(metadata.get("season")),
        "run_id": to_str(metadata.get("run_id")),
        "ingested_at": parse_timestamp(metadata.get("ingested_at")),
        "source_file": source_file,
    }


def _responses(payload: Any) -> list[Any]:
    items = dig(payload, "response")
    if not isinstance(items, list):
        return []
    # Algunos endpoints de API-Sports anidan grupos: [[...], [...]].
    flat: list[Any] = []
    for item in items:
        flat.extend(item if isinstance(item, list) else [item])
    return flat


def _finalize(entity: str, rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aplica tipos del esquema, descarta filas sin llave y deduplica (gana la última)."""

    columns = SCHEMAS[entity] + PARTITIONS[entity]
    keys = BUSINESS_KEYS[entity]
    unique: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        typed = {name: coerce(row.get(name), dtype) for name, dtype in columns}
        key = tuple(typed[name] for name in keys)
        if any(part is None for part in key):
            continue
        if any(typed[name] is None for name, _ in PARTITIONS[entity]):
            continue
        unique[key] = typed
    return list(unique.values())


def flatten_games(payload: Any, meta: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for record in _responses(payload):
        kickoff = game_kickoff(dig(record, "game.date"))
        row = {
            "game_id": dig(record, "game.id"),
            "stage": dig(record, "game.stage"),
            "week": dig(record, "game.week"),
            "kickoff": kickoff,
            "event_month": kickoff.strftime("%Y-%m") if kickoff else None,
            "venue_name": dig(record, "game.venue.name"),
            "venue_city": dig(record, "game.venue.city"),
            "status_short": dig(record, "game.status.short"),
            "status_long": dig(record, "game.status.long"),
            "league_name": dig(record, "league.name"),
            "home_team_id": dig(record, "teams.home.id"),
            "home_team_name": dig(record, "teams.home.name"),
            "away_team_id": dig(record, "teams.away.id"),
            "away_team_name": dig(record, "teams.away.name"),
            **meta,
        }
        for side in ("home", "away"):
            for api_name, column in SCORE_PARTS:
                row[f"{side}_{column}"] = dig(record, f"scores.{side}.{api_name}")
        rows.append(row)
    return _finalize("games", rows)


def flatten_teams(payload: Any, meta: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for record in _responses(payload):
        # /teams puede devolver objetos planos {id, name, ...} o {team: {...}}.
        rows.append(
            {
                "team_id": first_of(record, ["id", "team.id"]),
                "team_name": first_of(record, ["name", "team.name"]),
                "team_code": first_of(record, ["code", "team.code"]),
                "city": first_of(record, ["city", "team.city"]),
                "coach": first_of(record, ["coach", "team.coach"]),
                "owner": first_of(record, ["owner", "team.owner"]),
                "stadium": first_of(record, ["stadium", "team.stadium"]),
                "established_year": first_of(record, ["established", "team.established"]),
                "logo_url": first_of(record, ["logo", "team.logo"]),
                **meta,
            }
        )
    return _finalize("teams", rows)


def flatten_standings(payload: Any, meta: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for record in _responses(payload):
        rows.append(
            {
                "position": dig(record, "position"),
                "team_id": dig(record, "team.id"),
                "team_name": dig(record, "team.name"),
                "conference": dig(record, "conference"),
                "division": dig(record, "division"),
                "won": dig(record, "won"),
                "lost": dig(record, "lost"),
                "ties": dig(record, "ties"),
                "points_for": dig(record, "points.for"),
                "points_against": dig(record, "points.against"),
                "points_difference": dig(record, "points.difference"),
                "record_home": dig(record, "records.home"),
                "record_road": dig(record, "records.road"),
                "record_conference": dig(record, "records.conference"),
                "record_division": dig(record, "records.division"),
                "streak": dig(record, "streak"),
                **meta,
            }
        )
    return _finalize("standings", rows)


FLATTENERS: dict[str, Callable[[Any, Mapping[str, Any]], list[dict[str, Any]]]] = {
    "games": flatten_games,
    "teams": flatten_teams,
    "standings": flatten_standings,
}


def flatten_document(entity: str, document: Mapping[str, Any], source_file: str) -> list[dict[str, Any]]:
    """Documento raw completo ({metadata, payload}) -> filas tipadas."""

    return FLATTENERS[entity](document.get("payload") or {}, run_metadata(document, source_file))


def raw_key(raw_prefix: str, entity: str, ingestion_date: str, run_id: str) -> str:
    return (
        f"{raw_prefix}/source=api_sports/entity={entity}/"
        f"ingestion_date={ingestion_date}/run_id={run_id}.json"
    )


def season_prefixes(curated_prefix: str, entity: str, rows: Iterable[Mapping[str, Any]]) -> list[str]:
    pairs = sorted({(row["league_id"], row["season"]) for row in rows})
    return [
        f"{curated_prefix}/{entity}/league_id={league_id}/season={season}/"
        for league_id, season in pairs
    ]


def delete_prefix(s3: Any, bucket: str, prefix: str) -> int:
    """Borra todos los objetos bajo ``prefix`` (lotes de 1000)."""

    deleted = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        for start in range(0, len(objects), 1000):
            batch = objects[start : start + 1000]
            response = s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
            if response.get("Errors"):
                raise RuntimeError(f"No se pudieron borrar objetos en {prefix}: {response['Errors'][:3]}")
            deleted += len(batch)
    return deleted


# --------------------------------------------------------------------------
# Ejecución en Glue (única parte que usa Spark y awsglue).
# --------------------------------------------------------------------------


def _spark_schema(entity: str) -> Any:
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    spark_types = {
        "int": IntegerType(),
        "bigint": LongType(),
        "string": StringType(),
        "timestamp": TimestampType(),
    }
    return StructType(
        [
            StructField(name, spark_types[dtype], True)
            for name, dtype in SCHEMAS[entity] + PARTITIONS[entity]
        ]
    )


def main() -> None:
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "BUCKET", "RAW_PREFIX", "CURATED_PREFIX", "INGESTION_RUN_ID", "INGESTION_DATE"],
    )
    bucket = args["BUCKET"]
    raw_prefix = args["RAW_PREFIX"].strip("/")
    curated_prefix = args["CURATED_PREFIX"].strip("/")

    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

    s3 = boto3.client("s3")
    counts: dict[str, int] = {}
    try:
        for entity in ENTITIES:
            key = raw_key(raw_prefix, entity, args["INGESTION_DATE"], args["INGESTION_RUN_ID"])
            print(f"[{entity}] leyendo s3://{bucket}/{key}")
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            rows = flatten_document(entity, json.loads(body), f"s3://{bucket}/{key}")
            if not rows:
                raise RuntimeError(
                    f"[{entity}] el JSON no produjo filas válidas (sin llave o sin fecha). "
                    f"Revisa s3://{bucket}/{key}"
                )

            for prefix in season_prefixes(curated_prefix, entity, rows):
                removed = delete_prefix(s3, bucket, prefix)
                print(f"[{entity}] borrados {removed} objetos previos en {prefix}")

            columns = [name for name, _ in SCHEMAS[entity] + PARTITIONS[entity]]
            frame = spark.createDataFrame(
                [tuple(row[name] for name in columns) for row in rows],
                schema=_spark_schema(entity),
            )
            partition_columns = [name for name, _ in PARTITIONS[entity]]
            (
                frame.coalesce(1)
                .write.mode("append")
                .partitionBy(*partition_columns)
                .parquet(f"s3://{bucket}/{curated_prefix}/{entity}/")
            )
            counts[entity] = len(rows)
            print(f"[{entity}] escritas {len(rows)} filas")
    except Exception:
        print("ERROR en raw_to_curated:", file=sys.stderr)
        traceback.print_exc()
        raise

    print(f"Curated row counts: {counts}")
    job.commit()


if __name__ == "__main__" or "--JOB_NAME" in sys.argv:
    main()
