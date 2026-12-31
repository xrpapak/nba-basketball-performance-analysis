-- Section 1: Basic SQL exploration
-- Dialect: DuckDB. Runs against data/nba.duckdb built by `make db`.

-- 1. How many unique players exist in the dataset?
SELECT COUNT(DISTINCT Player) AS total_players
FROM season_stats;

-- 2. Top 10 scoring seasons by average points per player
SELECT Year,
       ROUND(AVG(PTS), 2) AS avg_points_per_player
FROM season_stats
WHERE PTS IS NOT NULL
GROUP BY Year
ORDER BY avg_points_per_player DESC
LIMIT 10;

-- 3. Most frequent team appearances
SELECT Tm AS team,
       COUNT(*) AS appearances
FROM season_stats
GROUP BY team
ORDER BY appearances DESC
LIMIT 10;

-- 4. How many players played more than 10 seasons?
SELECT COUNT(*) AS veteran_players
FROM (
  SELECT Player,
         COUNT(DISTINCT Year) AS active_seasons
  FROM season_stats
  GROUP BY Player
  HAVING active_seasons > 10
);

-- 5. Average age in the first season
WITH first_appearance AS (
  SELECT Player, MIN(Year) AS first_year
  FROM season_stats
  GROUP BY Player
),
joined AS (
  SELECT f.Player, f.first_year, p.born
  FROM first_appearance f
  JOIN players p
    ON f.Player = p.Player
  WHERE p.born IS NOT NULL
)
SELECT ROUND(AVG(first_year - CAST(born AS INTEGER)), 2) AS avg_age_first_season
FROM joined;
