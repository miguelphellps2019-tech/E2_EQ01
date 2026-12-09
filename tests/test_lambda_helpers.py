from __future__ import annotations

import importlib
import os
from datetime import datetime, timezone

os.environ.update(
    {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_SESSION_TOKEN": "testing",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "API_KEY_PARAMETER_NAME": "/test/key",
        "BUCKET_NAME": "test-bucket",
        "DDB_TABLE_NAME": "test-table",
        "GLUE_JOB_NAME": "test-job",
        "LEAGUE_ID": "1",
        "SEASON": "2026",
    }
)

app = importlib.import_module("src.lambda_ingest.app")


def test_logical_errors_supports_dictionary() -> None:
    assert app._logical_api_errors({"errors": {"season": "invalid"}}) == [
        "season: invalid"
    ]


def test_raw_key_is_deterministic() -> None:
    now = datetime(2026, 11, 18, 3, 10, tzinfo=timezone.utc)
    assert app._raw_key("games", "20261118-league-1", now) == (
        "raw/source=api_sports/entity=games/ingestion_date=2026-11-18/"
        "run_id=20261118-league-1.json"
    )


def test_game_item_shape() -> None:
    payload = {
        "response": [
            {
                "game": {
                    "id": 123,
                    "stage": "Regular Season",
                    "week": "Week 1",
                    "date": {"timezone": "UTC", "date": "2026-09-13", "time": "17:00", "timestamp": 1789318800},
                    "status": {"short": "FT", "long": "Finished"},
                },
                "league": {"id": 1, "season": "2026"},
                "teams": {
                    "home": {"id": 22, "name": "Pittsburgh Steelers"},
                    "away": {"id": 9, "name": "Cleveland Browns"},
                },
                "scores": {"home": {"total": 24}, "away": {"total": 20}},
            }
        ]
    }
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    item = app._game_items(payload, "run-1", now, 2026)[0]
    assert item["pk"] == "GAME#123"
    assert item["gsi1pk"] == "LEAGUE#1#SEASON#2026"
    assert item["kickoff"].startswith("2026-09-13T17:00")
    assert item["home_points"] == 24
    assert item["away_points"] == 20
    assert item["expires_at"] > int(now.timestamp())


def test_current_nfl_season_rolls_over_in_august() -> None:
    assert app._current_nfl_season(datetime(2026, 12, 9, tzinfo=timezone.utc)) == 2026
    assert app._current_nfl_season(datetime(2027, 1, 20, tzinfo=timezone.utc)) == 2026
    assert app._current_nfl_season(datetime(2027, 8, 1, tzinfo=timezone.utc)) == 2027


def test_plan_error_is_season_unavailable() -> None:
    payload = {"errors": {"plan": "Free plans do not have access to this season, try from 2022 to 2024."}, "response": []}
    try:
        app._validate_api_payload("games", payload)
    except app.SeasonUnavailableError:
        pass
    else:
        raise AssertionError("Se esperaba SeasonUnavailableError")


def test_validate_payload_rejects_empty_response() -> None:
    try:
        app._validate_api_payload("games", {"errors": [], "response": []})
    except app.ApiSportsError as exc:
        assert "cero registros" in str(exc)
    else:
        raise AssertionError("Se esperaba ApiSportsError")


def test_run_id_rejects_path_characters() -> None:
    try:
        app._validated_run_id("../../secret")
    except ValueError:
        pass
    else:
        raise AssertionError("Se esperaba ValueError")


def test_api_key_prefers_environment_variable(monkeypatch) -> None:
    monkeypatch.setenv("API_KEY", "  env-key  ")

    def fail_ssm(**_kwargs):
        raise AssertionError("SSM no debe consultarse si API_KEY existe")

    monkeypatch.setattr(app.ssm, "get_parameter", fail_ssm)
    assert app._api_key() == "env-key"


def test_api_key_falls_back_to_ssm(monkeypatch) -> None:
    monkeypatch.delenv("API_KEY", raising=False)
    monkeypatch.setattr(
        app.ssm,
        "get_parameter",
        lambda **_kwargs: {"Parameter": {"Value": "ssm-key"}},
    )
    assert app._api_key() == "ssm-key"
