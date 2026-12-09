"""Simulación local de la ingesta NFL completa, sin cuenta AWS ni API key.

- AWS (S3, DynamoDB, Glue) se simula con ``moto``.
- API-Sports American Football se simula con respuestas de ejemplo en
  ``tests/sample_api/`` (marcadores inventados de la AFC Norte, temporada 2026).

Ejecutar:  pytest -q tests/test_pipeline_simulation.py
Requiere:  pip install -r requirements-dev.txt  (incluye moto)
"""

from __future__ import annotations

import importlib
import io
import json
import urllib.error
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest

moto = pytest.importorskip("moto")

SAMPLE_DIR = Path(__file__).resolve().parent / "sample_api"
BUCKET = "e2-eq01-sim-bucket"
TABLE = "e2-eq01-sim-operational"
JOB = "e2-eq01-sim-raw-to-curated"
PLAN_ERROR = {
    "errors": {"plan": "Free plans do not have access to this season, try from 2023 to 2025."},
    "results": 0,
    "response": [],
}


class _FakeResponse(io.BytesIO):
    def __init__(self, body: bytes) -> None:
        super().__init__(body)
        self.headers = {
            "x-ratelimit-requests-limit": "100",
            "x-ratelimit-requests-remaining": "97",
            "Content-Type": "application/json",
        }

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False


def _fake_api(
    overrides: dict[str, dict] | None = None,
    calls: list[str] | None = None,
    unavailable_seasons: set[str] | None = None,
):
    overrides = overrides or {}
    unavailable_seasons = unavailable_seasons or set()

    def urlopen(request, timeout=None):  # noqa: ARG001 - misma firma que urllib
        url = urllib.parse.urlparse(request.full_url)
        endpoint = url.path.rsplit("/", 1)[-1]
        params = dict(urllib.parse.parse_qsl(url.query))
        assert url.netloc == "v1.american-football.api-sports.io"
        assert request.headers.get("X-apisports-key") == "sim-key"
        assert params["league"] == "1"
        if calls is not None:
            calls.append(f"{endpoint}:{params['season']}")
        if params["season"] in unavailable_seasons:
            payload = PLAN_ERROR
        elif endpoint in overrides:
            payload = overrides[endpoint]
        else:
            payload = json.loads((SAMPLE_DIR / f"{endpoint}.json").read_text(encoding="utf-8"))
        return _FakeResponse(json.dumps(payload).encode("utf-8"))

    return urlopen


@pytest.fixture()
def aws(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("BUCKET_NAME", BUCKET)
    monkeypatch.setenv("DDB_TABLE_NAME", TABLE)
    monkeypatch.setenv("GLUE_JOB_NAME", JOB)
    monkeypatch.setenv("API_KEY", "sim-key")
    monkeypatch.setenv("LEAGUE_ID", "1")
    monkeypatch.setenv("SEASON", "2026")
    monkeypatch.setenv("SEASON_FALLBACK_YEARS", "3")

    with moto.mock_aws():
        boto3.client("s3").create_bucket(Bucket=BUCKET)
        boto3.client("dynamodb").create_table(
            TableName=TABLE,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[
                {"AttributeName": name, "AttributeType": "S"}
                for name in ("pk", "sk", "gsi1pk", "gsi1sk")
            ],
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi1",
                    "KeySchema": [
                        {"AttributeName": "gsi1pk", "KeyType": "HASH"},
                        {"AttributeName": "gsi1sk", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        )
        boto3.client("glue").create_job(
            Name=JOB,
            Role="arn:aws:iam::123456789012:role/glue",
            Command={"Name": "glueetl", "ScriptLocation": f"s3://{BUCKET}/glue-assets/x.py"},
            ExecutionProperty={"MaxConcurrentRuns": 1},
        )
        # Los clientes boto3 del módulo se crean al importarlo: se recarga
        # dentro del mock para que apunten al AWS simulado.
        app = importlib.import_module("src.lambda_ingest.app")
        app = importlib.reload(app)
        yield app


def _context(ms: int = 300_000):
    return SimpleNamespace(aws_request_id="sim-request", get_remaining_time_in_millis=lambda: ms)


def test_full_ingestion_writes_raw_dynamodb_and_starts_glue(aws, monkeypatch):
    calls: list[str] = []
    monkeypatch.setattr(aws.urllib.request, "urlopen", _fake_api(calls=calls))

    result = aws.lambda_handler({"run_id": "sim-run-1"}, _context())

    # 1) Tres llamadas al API, una por endpoint, para la temporada 2026.
    assert calls == ["games:2026", "teams:2026", "standings:2026"]
    assert result["season"] == 2026
    assert result["seasons_skipped"] == []
    assert result["counts"] == {"games": 7, "teams": 4, "standings": 4}

    # 2) Tres objetos JSON en raw/ con metadatos + payload original.
    s3 = boto3.client("s3")
    keys = sorted(obj["Key"] for obj in s3.list_objects_v2(Bucket=BUCKET, Prefix="raw/")["Contents"])
    assert len(keys) == 3
    assert all(key.endswith("run_id=sim-run-1.json") for key in keys)
    body = json.loads(s3.get_object(Bucket=BUCKET, Key=keys[0])["Body"].read())
    assert body["metadata"]["sport"] == "american_football"
    assert body["metadata"]["season"] == 2026
    assert body["metadata"]["rate_limit"]["x-ratelimit-requests-remaining"] == "97"

    # 3) DynamoDB: 7 partidos + 1 registro de control de corrida.
    table = boto3.resource("dynamodb").Table(TABLE)
    game = table.get_item(Key={"pk": "GAME#9005", "sk": "LATEST"})["Item"]
    assert game["home_team_name"] == "Pittsburgh Steelers"
    assert game["status_short"] == "AOT"
    assert (game["home_points"], game["away_points"]) == (23, 20)
    assert game["kickoff"].startswith("2026-10-04T17:00")
    upcoming = table.get_item(Key={"pk": "GAME#9007", "sk": "LATEST"})["Item"]
    assert "home_points" not in upcoming  # partido no jugado: sin marcador
    run = table.get_item(Key={"pk": "RUN#sim-run-1", "sk": "METADATA"})["Item"]
    assert run["status"] == "GLUE_STARTED"
    assert run["season"] == 2026

    # 4) Glue recibió el run_id correcto.
    job_run = boto3.client("glue").get_job_run(JobName=JOB, RunId=result["glue_job_run_id"])
    assert job_run["JobRun"]["Arguments"]["--INGESTION_RUN_ID"] == "sim-run-1"


def test_falls_back_to_latest_season_in_plan(aws, monkeypatch):
    calls: list[str] = []
    monkeypatch.setattr(
        aws.urllib.request, "urlopen", _fake_api(calls=calls, unavailable_seasons={"2026"})
    )

    result = aws.lambda_handler({"run_id": "sim-run-fallback"}, _context())

    # 2026 se rechaza con una sola solicitud; 2025 se descarga completa.
    assert calls == ["games:2026", "games:2025", "teams:2025", "standings:2025"]
    assert result["season"] == 2025
    assert result["seasons_skipped"][0].startswith("2026: plan:")


def test_no_season_available_marks_run_failed(aws, monkeypatch):
    monkeypatch.setattr(
        aws.urllib.request,
        "urlopen",
        _fake_api(unavailable_seasons={"2026", "2025", "2024", "2023"}),
    )

    with pytest.raises(aws.ApiSportsError, match="Ninguna temporada"):
        aws.lambda_handler({"run_id": "sim-run-noseason"}, _context())

    listing = boto3.client("s3").list_objects_v2(Bucket=BUCKET, Prefix="raw/")
    assert listing.get("KeyCount", 0) == 0
    run = boto3.resource("dynamodb").Table(TABLE).get_item(
        Key={"pk": "RUN#sim-run-noseason", "sk": "METADATA"}
    )["Item"]
    assert run["status"] == "FAILED"


def test_quota_error_is_not_treated_as_missing_season(aws, monkeypatch):
    quota = {"errors": {"requests": "You have reached the request limit for the day"}, "response": []}
    calls: list[str] = []
    monkeypatch.setattr(
        aws.urllib.request, "urlopen", _fake_api(overrides={"games": quota}, calls=calls)
    )

    with pytest.raises(aws.ApiSportsError, match="request limit"):
        aws.lambda_handler({"run_id": "sim-run-quota"}, _context())
    assert calls == ["games:2026"]  # no gasta más cuota probando otras temporadas


def test_second_invocation_while_glue_running_does_not_fail(aws, monkeypatch):
    monkeypatch.setattr(aws.urllib.request, "urlopen", _fake_api())

    def concurrent_run(**_kwargs):
        raise aws.glue.exceptions.ConcurrentRunsExceededException(
            {"Error": {"Code": "ConcurrentRunsExceededException", "Message": "busy"}},
            "StartJobRun",
        )

    monkeypatch.setattr(aws.glue, "start_job_run", concurrent_run)
    monkeypatch.setattr(
        aws.glue,
        "get_job_runs",
        lambda **_kwargs: {"JobRuns": [{"Id": "jr_running", "JobRunState": "RUNNING"}]},
    )

    result = aws.lambda_handler({"run_id": "sim-run-dup"}, _context())

    assert result["glue_status"] == "GLUE_ALREADY_RUNNING"
    assert result["glue_job_run_id"] == "jr_running"


def test_retries_stop_when_lambda_is_out_of_time(aws, monkeypatch):
    attempts: list[int] = []

    def always_503(request, timeout=None):  # noqa: ARG001
        attempts.append(1)
        raise urllib.error.HTTPError(
            request.full_url, 503, "Service Unavailable", {}, io.BytesIO(b"down")
        )

    monkeypatch.setattr(aws.urllib.request, "urlopen", always_503)
    monkeypatch.setattr(aws.time, "sleep", lambda _s: None)

    # Solo quedan 30 s: tras el primer 503 no hay tiempo para otro intento de 25 s.
    with pytest.raises(aws.ApiSportsError, match="Sin tiempo restante"):
        aws.lambda_handler({"run_id": "sim-run-timeout"}, _context(ms=30_000))
    assert len(attempts) == 1
