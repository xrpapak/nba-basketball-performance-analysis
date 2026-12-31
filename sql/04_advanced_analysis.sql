-- Section 4: Advanced analytical queries
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.

-- 14. Most consistent scorers (lowest coefficient of variation in PTS)
WITH player_pts_stddev AS (
  SELECT Player,
         COUNT(*) AS seasons_played,
         ROUND(AVG(PTS), 2) AS avg_pts,
         ROUND(STDDEV(PTS), 2) AS std_dev_pts
  FROM season_stats
  WHERE PTS IS NOT NULL
  GROUP BY Player
  HAVING seasons_played >= 5
)
SELECT Player, seasons_played, avg_pts, std_dev_pts,
       ROUND(std_dev_pts / avg_pts, 2) AS consistency_ratio
FROM player_pts_stddev
ORDER BY consistency_ratio ASC
LIMIT 10;

-- 15. Biggest season-to-season improvement in scoring
WITH player_year_pts AS (
  SELECT Player, Year, PTS,
         LAG(PTS) OVER (PARTITION BY Player ORDER BY Year) AS prev_pts
  FROM season_stats
  WHERE PTS IS NOT NULL
),
improvements AS (
  SELECT Player, Year, PTS, prev_pts,
         PTS - prev_pts AS pts_diff
  FROM player_year_pts
  WHERE prev_pts IS NOT NULL
)
SELECT Player, Year, PTS, prev_pts, pts_diff
FROM improvements
ORDER BY pts_diff DESC
LIMIT 10;

-- 16. Biggest season-to-season scoring decline
-- Fixed: the original referenced an `improvements` CTE it never defined, so it
-- could not run. The CTE is now inlined.
WITH player_year_pts AS (
  SELECT Player, Year, PTS,
         LAG(PTS) OVER (PARTITION BY Player ORDER BY Year) AS prev_pts
  FROM season_stats
  WHERE PTS IS NOT NULL
),
improvements AS (
  SELECT Player, Year, PTS, prev_pts,
         PTS - prev_pts AS pts_diff
  FROM player_year_pts
  WHERE prev_pts IS NOT NULL
)
SELECT Player, Year, PTS, prev_pts, pts_diff
FROM improvements
ORDER BY pts_diff ASC
LIMIT 10;

-- 17. Best rookie scoring seasons (first year only)
WITH first_season AS (
  SELECT Player, MIN(Year) AS first_year
  FROM season_stats
  GROUP BY Player
),
rookie_stats AS (
  SELECT s.Player, s.Year, s.PTS
  FROM season_stats s
  JOIN first_season f
    ON s.Player = f.Player AND s.Year = f.first_year
  WHERE s.PTS IS NOT NULL
)
SELECT *
FROM rookie_stats
ORDER BY PTS DESC
LIMIT 10;

-- 18. All-time impact (PTS + AST + TRB)
SELECT Player,
       SUM(PTS) AS total_pts,
       SUM(AST) AS total_ast,
       SUM(TRB) AS total_reb,
       SUM(PTS + AST + TRB) AS total_contribution
FROM season_stats
WHERE PTS IS NOT NULL AND AST IS NOT NULL AND TRB IS NOT NULL
GROUP BY Player
ORDER BY total_contribution DESC
LIMIT 10;
