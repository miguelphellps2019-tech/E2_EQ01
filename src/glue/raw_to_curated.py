"""AWS Glue Spark job: API-Sports American Football (NFL) raw JSON -> curated Parquet.

Input layout
------------
s3://<bucket>/raw/source=api_sports/entity=<entity>/ingestion_date=YYYY-MM-DD/run_id=<id>.json

Output layout
-------------
games:     curated/games/league_id=<id>/season=<yyyy>/event_month=<yyyy-MM>/
teams:     curated/teams/league_id=<id>/season=<yyyy>/
standings: curated/standings/league_id=<id>/season=<yyyy>/

Cada endpoint es una fotografía completa de liga y temporada. El job lee solo
los tres objetos de la corrida actual, deduplica por llave de negocio y
reescribe la temporada. El esquema se infiere y cada campo se lee con ``opt``:
si API-Sports omite o renombra un campo, la columna queda NULL en vez de
romper el job, y el JSON original sigue en raw/ para reprocesar.
"""

from __future__ import annotations

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    date_format,
    explode_outer,
    input_file_name,
    lit,
    row_number,
    timestamp_seconds,
    to_timestamp,
)
from pyspark.sql.types import ArrayType, DataType, StringType, StructType
from pyspark.sql.window import Window

ARGS = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET",
        "RAW_PREFIX",
        "CURATED_PREFIX",
        "INGESTION_RUN_ID",
        "INGESTION_DATE",
    ],
)

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(ARGS["JOB_NAME"], ARGS)

BUCKET = ARGS["BUCKET"]
RAW_PREFIX = ARGS["RAW_PREFIX"].strip("/")
CURATED_PREFIX = ARGS["CURATED_PREFIX"].strip("/")
INGESTION_RUN_ID = ARGS["INGESTION_RUN_ID"]
INGESTION_DATE = ARGS["INGESTION_DATE"]

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.shuffle.partitions", "24")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("spark.sql.files.maxRecordsPerFile", "250000")
spark.conf.set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")


def raw_path(entity: str) -> str:
    return (
        f"s3://{BUCKET}/{RAW_PREFIX}/source=api_sports/entity={entity}/"
        f"ingestion_date={INGESTION_DATE}/run_id={INGESTION_RUN_ID}.json"
    )


def curated_path(entity: str) -> str:
    return f"s3://{BUCKET}/{CURATED_PREFIX}/{entity}/"


def read_entity(entity: str) -> DataFrame:
    return (
        spark.read.option("multiLine", "true")
        .json(raw_path(entity))
        .withColumn("_source_file", input_file_name())
    )


def field_type(schema: StructType, path: str) -> DataType | None:
    """Tipo del campo anidado ``a.b.c`` o None si no existe en el JSON."""

    current: DataType = schema
    for part in path.split("."):
        if isinstance(current, ArrayType):
            current = current.elementType
        if not isinstance(current, StructType) or part not in current.fieldNames():
            return None
        current = current[part].dataType
    return current


def opt(df: DataFrame, path: str, dtype: str = "string") -> Column:
    """col(path).cast(dtype) si el campo existe; si no, NULL del tipo pedido."""

    if field_type(df.schema, path) is None:
        return lit(None).cast(dtype)
    parts = path.split(".")
    column = col(parts[0])
    for part in parts[1:]:
        column = column.getField(part)
    return column.cast(dtype)


def first_of(df: DataFrame, paths: list[str], dtype: str = "string") -> Column:
    return coalesce(*[opt(df, path, dtype) for path in paths])


def latest_by(df: DataFrame, business_keys: list[str]) -> DataFrame:
    window = Window.partitionBy(*business_keys).orderBy(col("ingested_at").desc())
    return df.withColumn("_row_number", row_number().over(window)).filter(
        col("_row_number") == 1
    ).drop("_row_number")


def purge_league_seasons(df: DataFrame, entity: str) -> None:
    """Borra curated/<entity>/league_id=X/season=Y/ antes de reescribir.

    Con partitionOverwriteMode=dynamic solo se reemplazan las particiones que
    reciben filas. Si un partido se reprograma a otro mes, su versión anterior
    quedaría en la partición vieja y Athena lo contaría dos veces. Como cada
    corrida trae la temporada completa, se reemplaza la temporada entera.
    """

    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    for row in df.select("league_id", "season").distinct().collect():
        path = jvm.org.apache.hadoop.fs.Path(
            f"{curated_path(entity)}league_id={row['league_id']}/season={row['season']}/"
        )
        fs = path.getFileSystem(hadoop_conf)
        if fs.exists(path):
            fs.delete(path, True)


def write_partitioned(df: DataFrame, entity: str, partition_columns: list[str]) -> None:
    (
        df.repartition(*[col(name) for name in partition_columns])
        .write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy(*partition_columns)
        .parquet(curated_path(entity))
    )


def finish(df: DataFrame, entity: str, keys: list[str], partitions: list[str]) -> int:
    latest = latest_by(df, keys).cache()
    row_count = latest.count()
    if row_count == 0:
        raise RuntimeError(f"La transformación {entity} produjo cero filas.")
    purge_league_seasons(latest, entity)
    write_partitioned(latest, entity, partitions)
    latest.unpersist()
    return row_count


def exploded(entity: str) -> DataFrame:
    raw = read_entity(entity)
    return raw.select(
        col("metadata.run_id").alias("run_id"),
        to_timestamp(col("metadata.ingested_at")).alias("ingested_at"),
        col("metadata.league_id").cast("int").alias("league_id"),
        col("metadata.season").cast("int").alias("season"),
        col("_source_file").alias("source_file"),
        explode_outer(col("payload.response")).alias("r"),
    )


def kickoff_column(df: DataFrame) -> Column:
    """game.date como {timestamp, date, time} o como texto ISO."""

    candidates = []
    if field_type(df.schema, "r.game.date.timestamp") is not None:
        candidates.append(timestamp_seconds(opt(df, "r.game.date.timestamp", "bigint")))
    if field_type(df.schema, "r.game.date.date") is not None:
        candidates.append(
            to_timestamp(
                concat_ws(" ", opt(df, "r.game.date.date"), coalesce(opt(df, "r.game.date.time"), lit("00:00"))),
                "yyyy-MM-dd HH:mm",
            )
        )
    if isinstance(field_type(df.schema, "r.game.date"), StringType):
        candidates.append(to_timestamp(col("r.game.date")))
    return coalesce(*candidates) if candidates else lit(None).cast("timestamp")


def transform_games() -> int:
    df = exploded("games")
    kickoff = kickoff_column(df)
    score_columns = []
    for side in ("home", "away"):
        for part in ("quarter_1", "quarter_2", "quarter_3", "quarter_4", "overtime", "total"):
            name = f"{side}_{'points' if part == 'total' else part.replace('quarter_', 'q')}"
            score_columns.append(opt(df, f"r.scores.{side}.{part}", "int").alias(name))

    games = df.select(
        opt(df, "r.game.id", "bigint").alias("game_id"),
        opt(df, "r.game.stage").alias("stage"),
        opt(df, "r.game.week").alias("week"),
        kickoff.alias("kickoff"),
        date_format(kickoff, "yyyy-MM").alias("event_month"),
        opt(df, "r.game.venue.name").alias("venue_name"),
        opt(df, "r.game.venue.city").alias("venue_city"),
        opt(df, "r.game.status.short").alias("status_short"),
        opt(df, "r.game.status.long").alias("status_long"),
        opt(df, "r.league.name").alias("league_name"),
        opt(df, "r.teams.home.id", "bigint").alias("home_team_id"),
        opt(df, "r.teams.home.name").alias("home_team_name"),
        opt(df, "r.teams.away.id", "bigint").alias("away_team_id"),
        opt(df, "r.teams.away.name").alias("away_team_name"),
        *score_columns,
        col("league_id"),
        col("season"),
        col("run_id"),
        col("ingested_at"),
        col("source_file"),
    ).filter(col("game_id").isNotNull() & col("event_month").isNotNull())

    return finish(games, "games", ["game_id"], ["league_id", "season", "event_month"])


def transform_teams() -> int:
    df = exploded("teams")
    # /teams puede devolver objetos planos {id, name, ...} o {team: {...}}.
    teams = df.select(
        first_of(df, ["r.id", "r.team.id"], "bigint").alias("team_id"),
        first_of(df, ["r.name", "r.team.name"]).alias("team_name"),
        first_of(df, ["r.code", "r.team.code"]).alias("team_code"),
        first_of(df, ["r.city", "r.team.city"]).alias("city"),
        first_of(df, ["r.coach", "r.team.coach"]).alias("coach"),
        first_of(df, ["r.owner", "r.team.owner"]).alias("owner"),
        first_of(df, ["r.stadium", "r.team.stadium"]).alias("stadium"),
        first_of(df, ["r.established", "r.team.established"], "int").alias("established_year"),
        first_of(df, ["r.logo", "r.team.logo"]).alias("logo_url"),
        col("league_id"),
        col("season"),
        col("run_id"),
        col("ingested_at"),
        col("source_file"),
    ).filter(col("team_id").isNotNull())

    return finish(teams, "teams", ["league_id", "season", "team_id"], ["league_id", "season"])


def transform_standings() -> int:
    df = exploded("standings")
    standings = df.select(
        opt(df, "r.position", "int").alias("position"),
        opt(df, "r.team.id", "bigint").alias("team_id"),
        opt(df, "r.team.name").alias("team_name"),
        opt(df, "r.conference").alias("conference"),
        opt(df, "r.division").alias("division"),
        opt(df, "r.won", "int").alias("won"),
        opt(df, "r.lost", "int").alias("lost"),
        opt(df, "r.ties", "int").alias("ties"),
        opt(df, "r.points.for", "int").alias("points_for"),
        opt(df, "r.points.against", "int").alias("points_against"),
        opt(df, "r.points.difference", "int").alias("points_difference"),
        opt(df, "r.records.home").alias("record_home"),
        opt(df, "r.records.road").alias("record_road"),
        opt(df, "r.records.conference").alias("record_conference"),
        opt(df, "r.records.division").alias("record_division"),
        opt(df, "r.streak").alias("streak"),
        col("league_id"),
        col("season"),
        col("run_id"),
        col("ingested_at"),
        col("source_file"),
    ).filter(col("team_id").isNotNull())

    return finish(standings, "standings", ["league_id", "season", "team_id"], ["league_id", "season"])


counts = {
    "games": transform_games(),
    "teams": transform_teams(),
    "standings": transform_standings(),
}
print(f"Curated row counts: {counts}")
job.commit()
