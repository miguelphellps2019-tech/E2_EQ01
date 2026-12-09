-- Consulta 2: puntos por mes en toda la liga frente al equipo foco ({{TEAM}}).
-- event_month es partición; solo se leen las columnas necesarias del Parquet.
SELECT
    event_month,
    COUNT(*) AS league_games,
    ROUND(AVG(home_points + away_points), 1) AS league_avg_total_points,
    SUM(CASE WHEN '{{TEAM}}' IN (home_team_name, away_team_name) THEN 1 ELSE 0 END) AS team_games,
    SUM(
        CASE
            WHEN home_team_name = '{{TEAM}}' THEN home_points
            WHEN away_team_name = '{{TEAM}}' THEN away_points
            ELSE 0
        END
    ) AS team_points_for,
    SUM(
        CASE
            WHEN home_team_name = '{{TEAM}}' THEN away_points
            WHEN away_team_name = '{{TEAM}}' THEN home_points
            ELSE 0
        END
    ) AS team_points_against
FROM {{DATABASE}}.games
WHERE league_id = {{LEAGUE_ID}}
  AND season = {{SEASON}}
  AND event_month BETWEEN '{{SEASON}}-08' AND '{{NEXT_SEASON}}-03'
  AND status_short IN ('FT', 'AOT')
GROUP BY event_month
ORDER BY event_month;
