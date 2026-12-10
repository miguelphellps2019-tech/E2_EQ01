-- Consulta 1: bitácora de partidos del equipo foco ({{TEAM}}) en la temporada.
-- Filtra por las particiones league_id/season/event_month para escanear solo esa temporada.
-- stage distingue pretemporada, temporada regular y playoffs (la API repite "Week 1..3").
-- game_date está en UTC: los partidos nocturnos de EE. UU. aparecen con fecha del día siguiente.
SELECT
    stage,
    week,
    CAST(kickoff AS DATE) AS game_date,
    CASE WHEN home_team_name = '{{TEAM}}' THEN 'Local' ELSE 'Visitante' END AS venue,
    CASE WHEN home_team_name = '{{TEAM}}' THEN away_team_name ELSE home_team_name END AS opponent,
    CASE WHEN home_team_name = '{{TEAM}}' THEN home_points ELSE away_points END AS points_for,
    CASE WHEN home_team_name = '{{TEAM}}' THEN away_points ELSE home_points END AS points_against,
    CASE
        WHEN status_short NOT IN ('FT', 'AOT') THEN 'Pendiente'
        WHEN (CASE WHEN home_team_name = '{{TEAM}}' THEN home_points - away_points ELSE away_points - home_points END) > 0 THEN 'G'
        WHEN home_points = away_points THEN 'E'
        ELSE 'P'
    END AS result,
    status_short
FROM {{DATABASE}}.games
WHERE league_id = {{LEAGUE_ID}}
  AND season = {{SEASON}}
  AND event_month BETWEEN '{{SEASON}}-08' AND '{{NEXT_SEASON}}-03'
  AND '{{TEAM}}' IN (home_team_name, away_team_name)
ORDER BY kickoff;
