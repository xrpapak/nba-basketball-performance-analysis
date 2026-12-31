-- Section 2: Player performance with window functions
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.

-- 6. Rolling average (last 3 seasons) of player points
SELECT Player, Year, PTS,
       ROUND(AVG(PTS) OVER (
           PARTITION BY Player
           ORDER BY Year
           ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       ), 2) AS rolling_avg_pts
FROM season_stats
WHERE PTS IS NOT NULL
ORDER BY Player, Year;

-- 7. Top scorers per season (ranked)
SELECT Year,
       Player,
       PTS,
       RANK() OVER (
         PARTITION BY Year
         ORDER BY PTS DESC
       ) AS season_rank
FROM season_stats
WHERE PTS IS NOT NULL
ORDER BY Year, season_rank;

-- 8. Career total points per player
SELECT Player,
       SUM(PTS) AS total_points
FROM season_stats
WHERE PTS IS NOT NULL
GROUP BY Player
ORDER BY total_points DESC
LIMIT 10;

-- 9. Players who ranked top 3 in scoring multiple times
WITH ranked AS (
  SELECT Year,
         Player,
         PTS,
         RANK() OVER (
           PARTITION BY Year
           ORDER BY PTS DESC
         ) AS season_rank
  FROM season_stats
  WHERE PTS IS NOT NULL
)
SELECT Player,
       COUNT(*) AS top_3_appearances
FROM ranked
WHERE season_rank <= 3
GROUP BY Player
ORDER BY top_3_appearances DESC
LIMIT 10;
