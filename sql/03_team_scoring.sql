-- Section 3: Team-level scoring insights
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.
-- Every query here excludes Tm = 'TOT' so traded players are not double counted.

-- 10. Highest team scoring totals in a single season
SELECT Year,
       Tm AS team,
       ROUND(SUM(PTS), 2) AS total_team_points
FROM season_stats
WHERE Tm <> 'TOT' AND PTS IS NOT NULL
GROUP BY Year, team
ORDER BY total_team_points DESC
LIMIT 10;

-- 11. Team scoring productivity by decade
WITH decade_stats AS (
  SELECT
    Tm AS team,
    FLOOR(Year / 10) * 10 AS decade,
    ROUND(SUM(PTS), 2) AS total_points
  FROM season_stats
  WHERE Tm <> 'TOT' AND PTS IS NOT NULL
  GROUP BY team, decade
)
SELECT *
FROM decade_stats
ORDER BY decade, total_points DESC;

-- 12. Players who contributed the highest % of team points
-- Fixed: the original joined on (Year, team) only, so it returned one row per
-- player instead of the team's leading scorer. The rank filter makes it exact.
WITH team_totals AS (
  SELECT Year, Tm AS team, SUM(PTS) AS team_pts
  FROM season_stats
  WHERE Tm <> 'TOT' AND PTS IS NOT NULL
  GROUP BY Year, team
),
ranked AS (
  SELECT Year,
         Tm AS team,
         Player,
         PTS,
         RANK() OVER (PARTITION BY Year, Tm ORDER BY PTS DESC) AS rnk
  FROM season_stats
  WHERE Tm <> 'TOT' AND PTS IS NOT NULL
)
SELECT t.Year,
       t.team,
       r.Player,
       r.PTS AS top_player_pts,
       t.team_pts,
       ROUND(100 * r.PTS / t.team_pts, 2) AS pct_of_team_score
FROM team_totals t
JOIN ranked r
  ON t.Year = r.Year AND t.team = r.team AND r.rnk = 1
ORDER BY pct_of_team_score DESC
LIMIT 10;

-- 13. Most balanced teams: smallest gap between 1st and 2nd scorers
WITH team_players AS (
  SELECT Year,
         Tm AS team,
         Player,
         PTS,
         RANK() OVER (PARTITION BY Year, Tm ORDER BY PTS DESC) AS rnk
  FROM season_stats
  WHERE Tm <> 'TOT' AND PTS IS NOT NULL
),
filtered AS (
  SELECT Year,
         team,
         MAX(CASE WHEN rnk = 1 THEN PTS END) AS top1,
         MAX(CASE WHEN rnk = 2 THEN PTS END) AS top2
  FROM team_players
  WHERE rnk <= 2
  GROUP BY Year, team
)
SELECT Year, team, top1, top2,
       ROUND(top1 - top2, 2) AS diff
FROM filtered
WHERE top2 IS NOT NULL
ORDER BY diff ASC
LIMIT 10;
