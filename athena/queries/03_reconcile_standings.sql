-- Consulta 3: reconcilia la tabla oficial (standings) con el récord calculado desde games.
-- Solo temporada regular; el equipo foco ({{TEAM}}) se marca con is_focus_team.
WITH team_results AS (
    SELECT
        home_team_id AS team_id,
        CASE WHEN home_points > away_points THEN 1 ELSE 0 END AS win,
        CASE WHEN home_points < away_points THEN 1 ELSE 0 END AS loss,
        CASE WHEN home_points = away_points THEN 1 ELSE 0 END AS tie
    FROM {{DATABASE}}.games
    WHERE league_id = {{LEAGUE_ID}}
      AND season = {{SEASON}}
      AND event_month BETWEEN '{{SEASON}}-08' AND '{{NEXT_SEASON}}-03'
      AND status_short IN ('FT', 'AOT')
      AND stage = 'Regular Season'

    UNION ALL

    SELECT
        away_team_id AS team_id,
        CASE WHEN away_points > home_points THEN 1 ELSE 0 END AS win,
        CASE WHEN away_points < home_points THEN 1 ELSE 0 END AS loss,
        CASE WHEN away_points = home_points THEN 1 ELSE 0 END AS tie
    FROM {{DATABASE}}.games
    WHERE league_id = {{LEAGUE_ID}}
      AND season = {{SEASON}}
      AND event_month BETWEEN '{{SEASON}}-08' AND '{{NEXT_SEASON}}-03'
      AND status_short IN ('FT', 'AOT')
      AND stage = 'Regular Season'
),
calculated AS (
    SELECT team_id, SUM(win) AS calc_won, SUM(loss) AS calc_lost, SUM(tie) AS calc_ties
    FROM team_results
    GROUP BY team_id
)
SELECT
    s.conference,
    s.division,
    s.position,
    s.team_name,
    s.won AS official_won,
    s.lost AS official_lost,
    s.ties AS official_ties,
    c.calc_won,
    c.calc_lost,
    c.calc_ties,
    (s.won - c.calc_won) + (s.lost - c.calc_lost) + (s.ties - c.calc_ties) AS difference,
    s.team_name = '{{TEAM}}' AS is_focus_team
FROM {{DATABASE}}.standings AS s
LEFT JOIN calculated AS c
    ON s.team_id = c.team_id
WHERE s.league_id = {{LEAGUE_ID}}
  AND s.season = {{SEASON}}
ORDER BY s.conference, s.division, s.position;
