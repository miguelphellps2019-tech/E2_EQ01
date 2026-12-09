"""Simulación local de la ingesta completa, sin cuenta AWS ni API key.

- AWS (S3, DynamoDB, Glue) se simula con ``moto``.
- API-Football se simula con respuestas de ejemplo en ``tests/sample_api/``.

Ejecutar:  pytest -q tests/test_pipeline_simulation.py
Requiere:  pip install -r requirements-dev.txt  (incluye moto)
"""

from __future__ import annotations

import importlib
import io
import json
import os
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


def _fake_api(overrides: dict[str, dict] | None = None, calls: list[str] | None = None):
    overrides = overrides or {}

    def urlopen(request, timeout=None):  # noqa: ARG001 - misma firma que urllib
        url = urllib.parse.urlparse(request.full_url)
        endpoint = url.path.rsplit("/", 1)[-1]
        assert request.headers.get("X-apisports-key") == "sim-key"
        if calls is not None:
            calls.append(endpoint)
        if endpoint in overrides:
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
    monkeypatch.setenv("LEAGUE_ID", "39")
    monkeypatch.setenv("SEASON", "2024")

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

    # 1) Tres llamadas al API, una por endpoint.
    assert calls == ["fixtures", "teams", "standings"]
    assert result["counts"] == {"fixtures": 4, "teams": 4, "standings": 1}

    # 2) Tres objetos JSON en raw/ con metadatos + payload original.
    keys = sorted(
        obj["Key"]
        for obj in boto3.client("s3").list_objects_v2(Bucket=BUCKET, Prefix="raw/")["Contents"]
    )
    assert len(keys) == 3
    assert all(key.endswith("run_id=sim-run-1.json") for key in keys)
    body = json.loads(
        boto3.client("s3").get_object(Bucket=BUCKET, Key=keys[0])["Body"].read()
    )
    assert body["metadata"]["run_id"] == "sim-run-1"
    assert body["metadata"]["rate_limit"]["x-ratelimit-requests-remaining"] == "97"
    assert "response" in body["payload"]

    # 3) DynamoDB: 4 fixtures + 1 registro de control de corrida.
    table = boto3.resource("dynamodb").Table(TABLE)
    fixture = table.get_item(Key={"pk": "FIXTURE#1001", "sk": "LATEST"})["Item"]
    assert fixture["home_team_name"] == "Manchester United"
    assert fixture["home_goals"] == 2
    run = table.get_item(Key={"pk": "RUN#sim-run-1", "sk": "METADATA"})["Item"]
    assert run["status"] == "GLUE_STARTED"
    assert run["glue_job_run_id"] == result["glue_job_run_id"]

    # 4) Glue recibió el run_id y la fecha de ingesta correctos.
    job_run = boto3.client("glue").get_job_run(JobName=JOB, RunId=result["glue_job_run_id"])
    assert job_run["JobRun"]["Arguments"]["--INGESTION_RUN_ID"] == "sim-run-1"
    assert result["glue_status"] == "GLUE_STARTED"


def test_api_logical_error_marks_run_failed_and_writes_nothing(aws, monkeypatch):
    error_payload = {"errors": {"requests": "You have reached the request limit for the day"}, "response": []}
    monkeypatch.setattr(
        aws.urllib.request, "urlopen", _fake_api(overrides={"teams": error_payload})
    )

    with pytest.raises(aws.ApiSportsError, match="request limit"):
        aws.lambda_handler({"run_id": "sim-run-err"}, _context())

    # No queda una fotografía parcial en raw/.
    listing = boto3.client("s3").list_objects_v2(Bucket=BUCKET, Prefix="raw/")
    assert listing.get("KeyCount", 0) == 0
    # La corrida queda registrada como FAILED con el motivo.
    run = boto3.resource("dynamodb").Table(TABLE).get_item(
        Key={"pk": "RUN#sim-run-err", "sk": "METADATA"}
    )["Item"]
    assert run["status"] == "FAILED"
    assert "request limit" in run["error_message"]


def test_empty_response_is_rejected(aws, monkeypatch):
    empty = {"errors": [], "results": 0, "response": []}
    monkeypatch.setattr(aws.urllib.request, "urlopen", _fake_api(overrides={"fixtures": empty}))
    with pytest.raises(aws.ApiSportsError, match="cero registros"):
        aws.lambda_handler({"run_id": "sim-run-empty"}, _context())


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
    run = boto3.resource("dynamodb").Table(TABLE).get_item(
        Key={"pk": "RUN#sim-run-dup", "sk": "METADATA"}
    )["Item"]
    assert run["status"] == "GLUE_ALREADY_RUNNING"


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
