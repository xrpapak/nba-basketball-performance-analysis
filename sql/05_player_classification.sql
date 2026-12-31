-- Section 5: Player classification
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.
--
-- Fixed: the original query aggregated every row, including Tm = 'TOT' season
-- totals, so players who changed teams mid-season were counted twice. Excluding
-- TOT changes the published result from 33 All-Arounders / 5 Scorers to
-- 28 All-Arounders / 4 Scorers.
--
-- Caveat: the thresholds below are hard coded and put 98.6% of players in
-- "Role Player". Phase 2 replaces them with clustering on era-normalised rates.

-- 19a. Categorize players into Scorer, Playmaker, Rebounder, All-Arounder, Role Player
WITH player_totals AS (
  SELECT Player,
         SUM(PTS) AS total_pts,
         SUM(AST) AS total_ast,
         SUM(TRB) AS total_reb
  FROM season_stats
  WHERE Tm <> 'TOT'
    AND PTS IS NOT NULL AND AST IS NOT NULL AND TRB IS NOT NULL
  GROUP BY Player
),
typed_players AS (
  SELECT *,
         CASE
           WHEN total_pts >= 20000 AND total_ast < 5000 AND total_reb < 5000 THEN 'Scorer'
           WHEN total_ast >= 6000 AND total_pts < 15000 AND total_reb < 5000 THEN 'Playmaker'
           WHEN total_reb >= 10000 AND total_pts < 15000 AND total_ast < 3000 THEN 'Rebounder'
           WHEN total_pts >= 15000 AND total_ast >= 4000 AND total_reb >= 5000 THEN 'All-Arounder'
           ELSE 'Role Player'
         END AS player_type
  FROM player_totals
)
SELECT player_type,
       COUNT(*) AS count_players
FROM typed_players
GROUP BY player_type
ORDER BY count_players DESC;

-- 19b. The same classification, player by player
WITH player_totals AS (
  SELECT Player,
         SUM(PTS) AS total_pts,
         SUM(AST) AS total_ast,
         SUM(TRB) AS total_reb
  FROM season_stats
  WHERE Tm <> 'TOT'
    AND PTS IS NOT NULL AND AST IS NOT NULL AND TRB IS NOT NULL
  GROUP BY Player
),
typed_players AS (
  SELECT *,
         CASE
           WHEN total_pts >= 20000 AND total_ast < 5000 AND total_reb < 5000 THEN 'Scorer'
           WHEN total_ast >= 6000 AND total_pts < 15000 AND total_reb < 5000 THEN 'Playmaker'
           WHEN total_reb >= 10000 AND total_pts < 15000 AND total_ast < 3000 THEN 'Rebounder'
           WHEN total_pts >= 15000 AND total_ast >= 4000 AND total_reb >= 5000 THEN 'All-Arounder'
           ELSE 'Role Player'
         END AS player_type
  FROM player_totals
)
SELECT Player, total_pts, total_ast, total_reb, player_type
FROM typed_players
ORDER BY player_type, total_pts DESC;
