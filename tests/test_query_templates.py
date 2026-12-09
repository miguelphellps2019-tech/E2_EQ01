from pathlib import Path

from scripts.run_athena_queries import render_sql


def test_query_templates_are_fully_rendered() -> None:
    query_dir = Path(__file__).resolve().parents[1] / "athena" / "queries"
    for path in query_dir.glob("*.sql"):
        rendered = render_sql(path, "demo_db", 1, 2024, "Pittsburgh Steelers")
        assert "{{" not in rendered
        assert "demo_db" in rendered
        assert "league_id = 1" in rendered
        assert "2024" in rendered
        assert "2025" in rendered
        assert "Pittsburgh Steelers" in rendered


def test_team_name_quotes_are_escaped() -> None:
    query_dir = Path(__file__).resolve().parents[1] / "athena" / "queries"
    rendered = render_sql(query_dir / "01_team_game_log.sql", "demo_db", 1, 2024, "O'Team")
    assert "'O''Team'" in rendered
