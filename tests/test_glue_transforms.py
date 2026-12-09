"""Pruebas locales de la transformación de Glue (sin Spark ni Java).

El aplanado JSON -> filas es Python puro en ``src/glue/raw_to_curated.py``; aquí
se ejecuta con los datos de ejemplo de ``tests/sample_api/`` (inventados,
temporada 2024) envueltos igual que los escribe la Lambda en raw/.
"""

from __future__ import annotations

import importlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

glue_job = importlib.import_module("src.glue.raw_to_curated")

SAMPLE_DIR = Path(__file__).resolve().parent / "sample_api"
SOURCE = "s3://bucket/raw/x.json"


def _document(entity: str, payload: dict | None = None) -> dict:
    if payload is None:
        payload = json.loads((SAMPLE_DIR / f"{entity}.json").read_text(encoding="utf-8"))
    return {
        "metadata": {
            "run_id": "20261209-league-1",
            "ingested_at": "2026-12-09T03:10:00.123456+00:00",
            "league_id": 1,
            "season": 2024,
        },
        "payload": payload,
    }


def _rows(entity: str, payload: dict | None = None) -> list[dict]:
    return glue_job.flatten_document(entity, _document(entity, payload), SOURCE)


def test_games_rows_have_every_schema_column_with_python_types() -> None:
    rows = _rows("games")
    assert len(rows) == 7
    columns = [name for name, _ in glue_job.SCHEMAS["games"] + glue_job.PARTITIONS["games"]]
    for row in rows:
        assert list(row) == columns
        assert isinstance(row["game_id"], int)
        assert isinstance(row["kickoff"], datetime)
        assert row["kickoff"].tzinfo is not None
        assert isinstance(row["ingested_at"], datetime)
        assert (row["league_id"], row["season"]) == (1, 2024)
        assert row["source_file"] == SOURCE
        assert row["run_id"] == "20261209-league-1"


def test_steelers_overtime_win_is_flattened() -> None:
    game = next(row for row in _rows("games") if row["game_id"] == 9005)
    assert game["home_team_name"] == "Pittsburgh Steelers"
    assert game["status_short"] == "AOT"
    assert (game["home_points"], game["away_points"]) == (23, 20)
    assert game["kickoff"] == datetime(2024, 10, 4, 17, 0, tzinfo=timezone.utc)
    assert game["event_month"] == "2024-10"
    assert isinstance(game["home_q1"], int)


def test_unplayed_game_keeps_null_scores() -> None:
    game = next(row for row in _rows("games") if row["game_id"] == 9007)
    assert game["status_short"] == "NS"
    assert game["home_points"] is None and game["away_points"] is None
    assert game["event_month"] == "2024-12"


def test_duplicate_games_keep_last_version() -> None:
    payload = json.loads((SAMPLE_DIR / "games.json").read_text(encoding="utf-8"))
    updated = json.loads(json.dumps(payload["response"][0]))
    updated["game"]["status"]["short"] = "CANC"
    payload["response"].append(updated)
    rows = _rows("games", payload)
    assert len(rows) == 7
    assert next(row for row in rows if row["game_id"] == 9001)["status_short"] == "CANC"


def test_missing_fields_become_null_instead_of_failing() -> None:
    payload = {
        "response": [
            {"game": {"id": "77", "date": "2024-11-03T18:00:00+00:00"}},  # fecha como texto, sin equipos
            {"game": {"date": {"date": "2024-11-04", "time": None}}},  # sin id: se descarta
            {"game": {"id": 78}},  # sin fecha: no hay partición, se descarta
            "basura",
        ]
    }
    rows = _rows("games", payload)
    assert [row["game_id"] for row in rows] == [77]
    assert rows[0]["home_team_name"] is None
    assert rows[0]["home_points"] is None
    assert rows[0]["event_month"] == "2024-11"


def test_date_without_timestamp_uses_date_and_time() -> None:
    kickoff = glue_job.game_kickoff({"date": "2024-09-08", "time": "20:20", "timestamp": None})
    assert kickoff == datetime(2024, 9, 8, 20, 20, tzinfo=timezone.utc)


def test_teams_accepts_flat_and_nested_objects() -> None:
    rows = _rows("teams")
    assert len(rows) == 4
    steelers = next(row for row in rows if row["team_id"] == 22)
    assert steelers["team_code"] == "PIT"
    assert steelers["established_year"] == 1933

    nested = _rows("teams", {"response": [{"team": {"id": 5, "name": "Nested Team", "established": "1960"}}]})
    assert nested[0]["team_id"] == 5
    assert nested[0]["team_name"] == "Nested Team"
    assert nested[0]["established_year"] == 1960


def test_standings_flatten_points_and_records() -> None:
    rows = _rows("standings")
    assert len(rows) == 4
    steelers = next(row for row in rows if row["team_id"] == 22)
    assert steelers["division"] == "AFC North"
    assert (steelers["won"], steelers["lost"], steelers["ties"]) == (3, 0, 0)
    assert (steelers["points_for"], steelers["points_against"]) == (67, 57)
    assert steelers["streak"] == "W1"


def test_standings_accepts_nested_groups() -> None:
    record = json.loads((SAMPLE_DIR / "standings.json").read_text(encoding="utf-8"))["response"][0]
    rows = _rows("standings", {"response": [[record]]})
    assert [row["team_id"] for row in rows] == [22]


def test_season_prefixes_and_raw_key() -> None:
    rows = _rows("games")
    assert glue_job.season_prefixes("curated", "games", rows) == [
        "curated/games/league_id=1/season=2024/"
    ]
    assert glue_job.raw_key("raw", "games", "2026-12-09", "20261209-league-1") == (
        "raw/source=api_sports/entity=games/ingestion_date=2026-12-09/run_id=20261209-league-1.json"
    )


def test_delete_prefix_removes_previous_season(tmp_path) -> None:
    moto = pytest.importorskip("moto")
    import boto3

    with moto.mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="lake")
        for key in (
            "curated/games/league_id=1/season=2024/event_month=2024-09/a.parquet",
            "curated/games/league_id=1/season=2024/event_month=2024-10/b.parquet",
            "curated/games/league_id=1/season=2023/event_month=2023-10/c.parquet",
        ):
            s3.put_object(Bucket="lake", Key=key, Body=b"x")

        removed = glue_job.delete_prefix(s3, "lake", "curated/games/league_id=1/season=2024/")

        assert removed == 2
        left = [item["Key"] for item in s3.list_objects_v2(Bucket="lake")["Contents"]]
        assert left == ["curated/games/league_id=1/season=2023/event_month=2023-10/c.parquet"]
