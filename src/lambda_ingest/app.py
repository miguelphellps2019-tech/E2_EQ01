"""Ingesta programada desde API-Sports American Football (NFL) a un lago de datos AWS.

La función hace tres llamadas (games, teams, standings), guarda la respuesta
original más metadatos de ingesta en S3 raw/, actualiza una tabla operacional
pequeña en DynamoDB e inicia el job de AWS Glue.

Temporada: ``SEASON`` puede ser un año (p. ej. 2026) o ``auto`` (temporada NFL en
curso: el año actual a partir de agosto, el anterior de enero a julio). Si el
plan de API-Sports no incluye esa temporada y ``SEASON_FALLBACK_YEARS`` > 0, se
intenta con temporadas anteriores y se usa la más reciente disponible.

No requiere paquetes de terceros: boto3 viene en el runtime de Lambda y HTTP usa urllib.
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

import boto3

LOGGER = logging.getLogger()
LOGGER.setLevel(os.getenv("LOG_LEVEL", "INFO"))

API_BASE_URL = os.getenv("API_BASE_URL", "https://v1.american-football.api-sports.io").rstrip("/")
API_KEY_PARAMETER_NAME = os.getenv("API_KEY_PARAMETER_NAME", "")
BUCKET_NAME = os.environ["BUCKET_NAME"]
RAW_PREFIX = os.getenv("RAW_PREFIX", "raw").strip("/")
DDB_TABLE_NAME = os.environ["DDB_TABLE_NAME"]
GLUE_JOB_NAME = os.environ["GLUE_JOB_NAME"]
LEAGUE_ID = int(os.getenv("LEAGUE_ID", "1"))  # 1 = NFL
SEASON_SETTING = os.getenv("SEASON", "auto").strip().lower()
SEASON_FALLBACK_YEARS = int(os.getenv("SEASON_FALLBACK_YEARS", "3"))
PRIMARY_ENDPOINT = "games"
ENDPOINTS = tuple(
    endpoint.strip()
    for endpoint in os.getenv("ENDPOINTS", "games,teams,standings").split(",")
    if endpoint.strip()
)
GAME_TTL_DAYS = int(os.getenv("GAME_TTL_DAYS", "400"))
RUN_TTL_DAYS = int(os.getenv("RUN_TTL_DAYS", "30"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "25"))
HTTP_MAX_ATTEMPTS = int(os.getenv("HTTP_MAX_ATTEMPTS", "3"))

ssm = boto3.client("ssm")
s3 = boto3.client("s3")
glue = boto3.client("glue")
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(DDB_TABLE_NAME)


class ApiSportsError(RuntimeError):
    """Raised when API-Sports returns an HTTP or logical API error."""


class SeasonUnavailableError(ApiSportsError):
    """La temporada no está en el plan o todavía no tiene datos."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _compact_mapping(values: Mapping[str, Any]) -> dict[str, Any]:
    """Remove values DynamoDB should not store while preserving False and 0."""

    compact: dict[str, Any] = {}
    for key, value in values.items():
        if value is None or value == "":
            continue
        if isinstance(value, dict):
            nested = _compact_mapping(value)
            if nested:
                compact[key] = nested
        else:
            compact[key] = value
    return compact


def _to_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _current_nfl_season(now: datetime) -> int:
    """La temporada NFL N va de septiembre de N a febrero de N+1."""

    return now.year if now.month >= 8 else now.year - 1


def _candidate_seasons(now: datetime) -> list[int]:
    first = _current_nfl_season(now) if SEASON_SETTING == "auto" else int(SEASON_SETTING)
    return [first - offset for offset in range(SEASON_FALLBACK_YEARS + 1)]


def _api_key() -> str:
    # Opción 1: variable de entorno de Lambda (cifrada en reposo con KMS). Se usa
    # cuando una SCP de la organización bloquea ssm:PutParameter.
    env_value = os.getenv("API_KEY", "").strip()
    if env_value:
        return env_value

    # Opción 2: SSM Parameter Store SecureString.
    if not API_KEY_PARAMETER_NAME:
        raise RuntimeError("No hay API key: defina API_KEY o API_KEY_PARAMETER_NAME.")
    response = ssm.get_parameter(Name=API_KEY_PARAMETER_NAME, WithDecryption=True)
    value = response["Parameter"]["Value"].strip()
    if not value or value == "REPLACE_ME":
        raise RuntimeError(
            f"El parámetro SSM {API_KEY_PARAMETER_NAME!r} no contiene una API key válida."
        )
    return value


def _request_parameters(endpoint: str, season: int) -> dict[str, str]:
    return {"league": str(LEAGUE_ID), "season": str(season)}


def _logical_api_errors(payload: Mapping[str, Any]) -> list[str]:
    errors = payload.get("errors")
    if not errors:
        return []
    if isinstance(errors, dict):
        return [f"{key}: {value}" for key, value in errors.items()]
    if isinstance(errors, list):
        return [str(value) for value in errors]
    return [str(errors)]


def _validate_api_payload(endpoint: str, payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ApiSportsError(
            f"{endpoint} devolvió un JSON de tipo {type(payload).__name__}, no un objeto."
        )

    errors = payload.get("errors")
    logical_errors = _logical_api_errors(payload)
    if logical_errors:
        message = "; ".join(logical_errors)
        # {"plan": "Free plans do not have access to this season, try from 2022 to 2024."}
        if isinstance(errors, dict) and ("plan" in errors or "season" in errors):
            raise SeasonUnavailableError(message)
        raise ApiSportsError(message)

    response_items = payload.get("response")
    if not isinstance(response_items, list):
        raise ApiSportsError(f"{endpoint} no devolvió el arreglo 'response'.")
    if not response_items:
        raise SeasonUnavailableError(
            f"{endpoint} devolvió cero registros; se conserva la última corrida completa."
        )
    return payload


def _validated_run_id(value: Any) -> str:
    run_id = str(value)
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", run_id):
        raise ValueError(
            "run_id solo puede contener letras, números, punto, guion y guion bajo "
            "(máximo 128 caracteres)."
        )
    return run_id


def _get_json(
    endpoint: str, api_key: str, season: int, deadline: float | None = None
) -> tuple[dict[str, Any], dict[str, str], str]:
    """GET con reintentos. ``deadline`` (time.monotonic) evita que los reintentos
    excedan el timeout de Lambda: si no queda tiempo para otro intento, falla ya."""
    query = urllib.parse.urlencode(_request_parameters(endpoint, season))
    url = f"{API_BASE_URL}/{endpoint}?{query}"
    request = urllib.request.Request(
        url,
        method="GET",
        headers={
            "x-apisports-key": api_key,
            "Accept": "application/json",
            "User-Agent": "E2-EQ01-AWS-Data-Lake/1.0",
        },
    )

    last_error: Exception | None = None
    for attempt in range(1, HTTP_MAX_ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
                raw_body = response.read()
                payload = _validate_api_payload(
                    endpoint, json.loads(raw_body.decode("utf-8"))
                )

                response_headers = {
                    name.lower(): value
                    for name, value in response.headers.items()
                    if name.lower().startswith("x-ratelimit")
                }
                return payload, response_headers, url
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")[:1000]
            last_error = ApiSportsError(
                f"HTTP {exc.code} al consultar {endpoint}: {body or exc.reason}"
            )
            retryable = exc.code == 429 or 500 <= exc.code < 600
            if not retryable or attempt == HTTP_MAX_ATTEMPTS:
                raise last_error from exc
            retry_after = exc.headers.get("Retry-After")
            delay = float(retry_after) if retry_after and retry_after.isdigit() else 2 ** (attempt - 1)
        except SeasonUnavailableError:
            raise
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ApiSportsError) as exc:
            last_error = exc
            if isinstance(exc, ApiSportsError) or attempt == HTTP_MAX_ATTEMPTS:
                raise ApiSportsError(f"Fallo al consultar {endpoint}: {exc}") from exc
            delay = 2 ** (attempt - 1)

        delay += random.uniform(0, 0.5)
        if deadline is not None and time.monotonic() + delay + HTTP_TIMEOUT_SECONDS > deadline:
            raise ApiSportsError(
                f"Sin tiempo restante en Lambda para reintentar {endpoint}: {last_error}"
            )
        LOGGER.warning(
            "Reintentando endpoint=%s intento=%s/%s en %.2fs",
            endpoint,
            attempt + 1,
            HTTP_MAX_ATTEMPTS,
            delay,
        )
        time.sleep(delay)

    raise ApiSportsError(f"No fue posible consultar {endpoint}: {last_error}")


def _fetch_season(
    api_key: str, now: datetime, deadline: float | None
) -> tuple[int, dict[str, tuple[dict[str, Any], dict[str, str], str]], list[str]]:
    """Busca la temporada más reciente disponible empezando por ``games``.

    Solo cuando ``games`` responde con datos se piden los demás endpoints, así
    cada temporada rechazada cuesta una sola solicitud de la cuota diaria.
    """

    skipped: list[str] = []
    for season in _candidate_seasons(now):
        try:
            primary = _get_json(PRIMARY_ENDPOINT, api_key, season, deadline)
        except SeasonUnavailableError as exc:
            LOGGER.warning("Temporada %s no disponible: %s", season, exc)
            skipped.append(f"{season}: {exc}")
            continue
        fetched = {PRIMARY_ENDPOINT: primary}
        for endpoint in ENDPOINTS:
            if endpoint != PRIMARY_ENDPOINT:
                fetched[endpoint] = _get_json(endpoint, api_key, season, deadline)
        return season, fetched, skipped
    raise ApiSportsError(
        "Ninguna temporada candidata está disponible en el plan: " + " | ".join(skipped)
    )


def _raw_key(entity: str, run_id: str, now: datetime) -> str:
    return (
        f"{RAW_PREFIX}/source=api_sports/entity={entity}/"
        f"ingestion_date={now:%Y-%m-%d}/run_id={run_id}.json"
    )


def _write_raw(
    entity: str,
    payload: Mapping[str, Any],
    headers: Mapping[str, str],
    request_url: str,
    run_id: str,
    now: datetime,
    season: int,
) -> tuple[str, int]:
    wrapper = {
        "metadata": {
            "run_id": run_id,
            "ingested_at": now.isoformat(),
            "source": "api_sports",
            "sport": "american_football",
            "entity": entity,
            "league_id": LEAGUE_ID,
            "season": season,
            "request_url": request_url,
            "rate_limit": dict(headers),
        },
        "payload": payload,
    }
    body = json.dumps(wrapper, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    key = _raw_key(entity, run_id, now)
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=body,
        ContentType="application/json",
        Metadata={
            "source": "api-sports",
            "entity": entity,
            "run-id": run_id,
            "league-id": str(LEAGUE_ID),
            "season": str(season),
        },
    )
    return key, len(body)


def _game_datetime(date_block: Any) -> str | None:
    """game.date puede venir como objeto {date, time, timestamp} o como texto."""

    if isinstance(date_block, str):
        return date_block
    if not isinstance(date_block, dict):
        return None
    timestamp = _to_int(date_block.get("timestamp"))
    if timestamp:
        return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat()
    if date_block.get("date"):
        return f"{date_block['date']}T{date_block.get('time') or '00:00'}:00+00:00"
    return None


def _game_items(
    payload: Mapping[str, Any], run_id: str, now: datetime, season: int
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    expires_at = int((now + timedelta(days=GAME_TTL_DAYS)).timestamp())
    for record in payload.get("response", []):
        game = record.get("game") or {}
        teams = record.get("teams") or {}
        scores = record.get("scores") or {}
        status = game.get("status") or {}
        home = teams.get("home") or {}
        away = teams.get("away") or {}
        game_id = _to_int(game.get("id"))
        if game_id is None:
            continue
        kickoff = _game_datetime(game.get("date"))

        items.append(
            _compact_mapping(
                {
                    "pk": f"GAME#{game_id}",
                    "sk": "LATEST",
                    "gsi1pk": f"LEAGUE#{LEAGUE_ID}#SEASON#{season}",
                    "gsi1sk": kickoff or "9999-12-31T00:00:00+00:00",
                    "entity_type": "game",
                    "game_id": game_id,
                    "league_id": LEAGUE_ID,
                    "season": season,
                    "stage": game.get("stage"),
                    "week": game.get("week"),
                    "kickoff": kickoff,
                    "status_short": status.get("short"),
                    "status_long": status.get("long"),
                    "home_team_id": _to_int(home.get("id")),
                    "home_team_name": home.get("name"),
                    "away_team_id": _to_int(away.get("id")),
                    "away_team_name": away.get("name"),
                    "home_points": _to_int((scores.get("home") or {}).get("total")),
                    "away_points": _to_int((scores.get("away") or {}).get("total")),
                    "source_run_id": run_id,
                    "updated_at": now.isoformat(),
                    "expires_at": expires_at,
                }
            )
        )
    return items


def _write_operational_view(
    games_payload: Mapping[str, Any],
    run_id: str,
    now: datetime,
    season: int,
    counts: Mapping[str, int],
    raw_objects: Mapping[str, str],
) -> int:
    game_items = _game_items(games_payload, run_id, now, season)
    with table.batch_writer(overwrite_by_pkeys=["pk", "sk"]) as batch:
        for item in game_items:
            batch.put_item(Item=item)

    table.put_item(
        Item={
            "pk": f"RUN#{run_id}",
            "sk": "METADATA",
            "gsi1pk": "INGESTION_RUNS",
            "gsi1sk": now.isoformat(),
            "entity_type": "ingestion_run",
            "status": "RAW_READY",
            "league_id": LEAGUE_ID,
            "season": season,
            "counts": dict(counts),
            "raw_objects": dict(raw_objects),
            "created_at": now.isoformat(),
            "expires_at": int((now + timedelta(days=RUN_TTL_DAYS)).timestamp()),
        }
    )
    return len(game_items)


def _running_glue_job_run_id() -> str | None:
    """Devuelve el JobRunId que está en curso (si existe)."""

    response = glue.get_job_runs(JobName=GLUE_JOB_NAME, MaxResults=10)
    for job_run in response.get("JobRuns", []):
        if job_run.get("JobRunState") in {"STARTING", "RUNNING", "WAITING", "STOPPING"}:
            return job_run["Id"]
    return None


def _start_glue(run_id: str, ingestion_date: str) -> tuple[str | None, str]:
    """Inicia Glue. Si ya hay una corrida activa (max_concurrent_runs = 1), no
    falla: un reintento del Scheduler o una segunda invocación manual del mismo
    día reutilizan el job en curso en lugar de dejar la Lambda en error."""

    try:
        response = glue.start_job_run(
            JobName=GLUE_JOB_NAME,
            Arguments={
                "--INGESTION_RUN_ID": run_id,
                "--INGESTION_DATE": ingestion_date,
            },
        )
        job_run_id: str | None = response["JobRunId"]
        status = "GLUE_STARTED"
    except glue.exceptions.ConcurrentRunsExceededException:
        job_run_id = _running_glue_job_run_id()
        status = "GLUE_ALREADY_RUNNING"
        LOGGER.warning(
            "Glue ya tiene una corrida activa (%s); no se inicia otra para run_id=%s",
            job_run_id,
            run_id,
        )

    update_expression = "SET #s = :status"
    values: dict[str, Any] = {":status": status}
    if job_run_id:
        update_expression += ", glue_job_run_id = :job_run_id"
        values[":job_run_id"] = job_run_id
    table.update_item(
        Key={"pk": f"RUN#{run_id}", "sk": "METADATA"},
        UpdateExpression=update_expression,
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues=values,
    )
    return job_run_id, status


def _mark_run_failed(run_id: str, now: datetime, error: BaseException) -> None:
    """Deja rastro del fallo en DynamoDB sin ocultar la excepción original."""

    try:
        table.update_item(
            Key={"pk": f"RUN#{run_id}", "sk": "METADATA"},
            UpdateExpression=(
                "SET #s = :status, error_message = :error, failed_at = :failed_at, "
                "gsi1pk = if_not_exists(gsi1pk, :gsi1pk), "
                "gsi1sk = if_not_exists(gsi1sk, :gsi1sk), "
                "entity_type = if_not_exists(entity_type, :entity_type), "
                "expires_at = if_not_exists(expires_at, :expires_at)"
            ),
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":status": "FAILED",
                ":error": f"{type(error).__name__}: {error}"[:1000],
                ":failed_at": _utc_now().isoformat(),
                ":gsi1pk": "INGESTION_RUNS",
                ":gsi1sk": now.isoformat(),
                ":entity_type": "ingestion_run",
                ":expires_at": int((now + timedelta(days=RUN_TTL_DAYS)).timestamp()),
            },
        )
    except Exception:  # noqa: BLE001 - nunca enmascarar el error original
        LOGGER.exception("No se pudo registrar FAILED para run_id=%s", run_id)


def _deadline(context: Any) -> float | None:
    """Momento (time.monotonic) límite para llamadas HTTP: deja 20 s de margen
    para escribir en S3/DynamoDB e iniciar Glue antes del timeout de Lambda."""

    remaining = getattr(context, "get_remaining_time_in_millis", None)
    if not callable(remaining):
        return None
    return time.monotonic() + remaining() / 1000 - 20


def lambda_handler(event: Mapping[str, Any] | None, context: Any) -> dict[str, Any]:
    """Entrypoint used by EventBridge Scheduler and manual test invocations."""

    event = event or {}
    now = _utc_now()
    # Una fotografía raw determinista por día UTC: los reintentos sobrescriben
    # los mismos objetos en lugar de crear archivos pequeños duplicados.
    run_id = _validated_run_id(event.get("run_id") or f"{now:%Y%m%d}-league-{LEAGUE_ID}")
    invocation_id = getattr(context, "aws_request_id", str(uuid.uuid4()))
    LOGGER.info(
        "Inicio de ingesta run_id=%s invocation_id=%s league=%s season=%s endpoints=%s",
        run_id,
        invocation_id,
        LEAGUE_ID,
        SEASON_SETTING,
        ENDPOINTS,
    )

    try:
        if PRIMARY_ENDPOINT not in ENDPOINTS:
            raise RuntimeError(f"ENDPOINTS debe incluir '{PRIMARY_ENDPOINT}' para poblar DynamoDB.")

        api_key = _api_key()
        # Se descargan todos los endpoints antes de escribir, para que un fallo de
        # la fuente no deje una fotografía diaria incompleta.
        season, fetched, skipped = _fetch_season(api_key, now, _deadline(context))

        raw_objects: dict[str, str] = {}
        raw_bytes: dict[str, int] = {}
        counts: dict[str, int] = {}
        for endpoint, (payload, headers, request_url) in fetched.items():
            key, size = _write_raw(endpoint, payload, headers, request_url, run_id, now, season)
            raw_objects[endpoint] = f"s3://{BUCKET_NAME}/{key}"
            raw_bytes[endpoint] = size
            counts[endpoint] = int(payload.get("results", len(payload.get("response", []))))

        ddb_game_count = _write_operational_view(
            fetched[PRIMARY_ENDPOINT][0], run_id, now, season, counts, raw_objects
        )
        glue_job_run_id, glue_status = _start_glue(run_id, now.strftime("%Y-%m-%d"))
    except Exception as exc:
        LOGGER.exception("Ingesta fallida run_id=%s", run_id)
        _mark_run_failed(run_id, now, exc)
        raise

    response = {
        "run_id": run_id,
        "invocation_id": invocation_id,
        "league_id": LEAGUE_ID,
        "season": season,
        "season_requested": SEASON_SETTING,
        "seasons_skipped": skipped,
        "counts": counts,
        "raw_bytes": raw_bytes,
        "raw_objects": raw_objects,
        "dynamodb_game_items": ddb_game_count,
        "glue_job_name": GLUE_JOB_NAME,
        "glue_job_run_id": glue_job_run_id,
        "glue_status": glue_status,
    }
    LOGGER.info("Ingesta iniciada correctamente: %s", json.dumps(response, default=str))
    return response
